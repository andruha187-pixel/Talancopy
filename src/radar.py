"""BTC feed radar: parallel public WebSocket collectors, no trading.

Records receive-time observations from exchange feeds and the existing Polymarket
Chainlink stream. This is telemetry, not a claim that one venue always leads.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import sqlite3
import time
from dataclasses import dataclass
from typing import Any

import websockets

from config import settings

log = logging.getLogger("btc_radar")

@dataclass
class FeedState:
    name: str
    connected: bool = False
    last_rx: float = 0.0
    last_price: float | None = None
    updates: int = 0
    reconnects: int = 0
    last_error: str = ""

_FEEDS = {
    name: FeedState(name)
    for name in ("binance_spot", "binance_futures", "bybit_linear", "coinbase", "hyperliquid", "polymarket_chainlink")
}
_QUEUE: asyncio.Queue = asyncio.Queue(maxsize=30000)
_STOP = asyncio.Event()


def _db() -> sqlite3.Connection:
    path = settings.DB_PATH
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("""CREATE TABLE IF NOT EXISTS radar_ticks (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        source TEXT NOT NULL,
        recv_ts REAL NOT NULL,
        exchange_ts REAL,
        price REAL NOT NULL,
        bid REAL,
        ask REAL
    )""")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_radar_ticks_source_ts ON radar_ticks(source, recv_ts)")
    conn.commit()
    return conn


def _push(source: str, price: Any, bid: Any = None, ask: Any = None, exchange_ts: Any = None) -> None:
    try:
        p = float(price)
        b = float(bid) if bid not in (None, "") else None
        a = float(ask) if ask not in (None, "") else None
        et = float(exchange_ts) if exchange_ts not in (None, "") else None
        if p <= 0 or (b is not None and b <= 0) or (a is not None and a <= 0):
            return
    except (TypeError, ValueError):
        return
    now = time.time()
    state = _FEEDS[source]
    state.last_rx, state.last_price = now, p
    state.updates += 1
    try:
        _QUEUE.put_nowait((source, now, et, p, b, a))
    except asyncio.QueueFull:
        log.warning("BTC radar queue full; dropping tick from %s", source)


def on_chainlink_tick(asset: str, oracle_ts: float, price: float, received_ts: float) -> None:
    if str(asset).lower() == "btc":
        _FEEDS["polymarket_chainlink"].connected = True
        _push("polymarket_chainlink", price, exchange_ts=oracle_ts)


async def _writer() -> None:
    conn = _db()
    try:
        while True:
            first = await _QUEUE.get()
            batch = [first]
            deadline = asyncio.get_running_loop().time() + 0.4
            while len(batch) < 1000:
                timeout = deadline - asyncio.get_running_loop().time()
                if timeout <= 0:
                    break
                try:
                    batch.append(await asyncio.wait_for(_QUEUE.get(), timeout=timeout))
                except asyncio.TimeoutError:
                    break
            conn.executemany(
                "INSERT INTO radar_ticks(source,recv_ts,exchange_ts,price,bid,ask) VALUES(?,?,?,?,?,?)", batch
            )
            conn.commit()
            for _ in batch:
                _QUEUE.task_done()
    finally:
        conn.close()


async def _feed_loop(name: str, url: str, subscribe: dict | None, parser) -> None:
    state = _FEEDS[name]
    backoff = 1.0
    while not _STOP.is_set():
        try:
            async with websockets.connect(url, ping_interval=20, ping_timeout=20, open_timeout=10,
                                          close_timeout=3, max_size=2**20) as ws:
                state.connected = True
                state.last_error = ""
                if subscribe is not None:
                    await ws.send(json.dumps(subscribe))
                log.info("BTC radar connected: %s", name)
                async for raw in ws:
                    try:
                        msg = json.loads(raw)
                    except (TypeError, ValueError):
                        continue
                    try:
                        parser(msg)
                    except Exception as exc:  # noqa: BLE001
                        log.debug("BTC radar parser %s: %s", name, exc)
                backoff = 1.0
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            state.last_error = str(exc)[:180]
            log.warning("BTC radar %s disconnected: %s", name, state.last_error)
        finally:
            state.connected = False
        state.reconnects += 1
        await asyncio.sleep(backoff)
        backoff = min(30.0, backoff * 1.8)


def _binance_parser_for(source: str):
    def parse(msg: dict) -> None:
        bid, ask = msg.get("b"), msg.get("a")
        if bid is None or ask is None:
            return
        b, a = float(bid), float(ask)
        if b > 0 and a > 0:
            _push(source, (b + a) / 2, b, a, msg.get("E"))
    return parse


def _bybit_parser(msg: dict) -> None:
    data = msg.get("data") or {}
    bid, ask = data.get("bid1Price"), data.get("ask1Price")
    if bid and ask:
        b, a = float(bid), float(ask)
        _push("bybit_linear", (b + a) / 2, b, a, msg.get("ts"))


def _coinbase_parser(msg: dict) -> None:
    if msg.get("channel") != "ticker":
        return
    for event in msg.get("events", []):
        for tick in event.get("tickers", []):
            if tick.get("product_id") != "BTC-USD":
                continue
            bid, ask = tick.get("best_bid"), tick.get("best_ask")
            price = tick.get("price")
            if bid and ask:
                b, a = float(bid), float(ask)
                _push("coinbase", (b + a) / 2, b, a)
            elif price:
                _push("coinbase", price)


def _hyperliquid_parser(msg: dict) -> None:
    if msg.get("channel") != "allMids":
        return
    mids = (msg.get("data") or {}).get("mids") or {}
    if mids.get("BTC"):
        _push("hyperliquid", mids["BTC"])


async def run_forever() -> None:
    """Start all collectors. No API keys and no order placement are used."""
    _STOP.clear()
    chainlink_added = False
    try:
        from src import chainlink_feed
        chainlink_feed.add_listener(on_chainlink_tick)
        chainlink_added = True
    except Exception as exc:  # noqa: BLE001
        log.warning("BTC radar could not attach to Chainlink feed: %s", exc)

    writer = asyncio.create_task(_writer(), name="btc-radar-writer")
    jobs = [
        _feed_loop("binance_spot", "wss://stream.binance.com:9443/ws/btcusdt@bookTicker", None, _binance_parser_for("binance_spot")),
        _feed_loop("binance_futures", "wss://fstream.binance.com/ws/btcusdt@bookTicker", None, _binance_parser_for("binance_futures")),
        _feed_loop("bybit_linear", "wss://stream.bybit.com/v5/public/linear",
                   {"op": "subscribe", "args": ["tickers.BTCUSDT"]}, _bybit_parser),
        _feed_loop("coinbase", "wss://advanced-trade-ws.coinbase.com",
                   {"type": "subscribe", "channel": "ticker", "product_ids": ["BTC-USD"]}, _coinbase_parser),
        _feed_loop("hyperliquid", "wss://api.hyperliquid.xyz/ws",
                   {"method": "subscribe", "subscription": {"type": "allMids"}}, _hyperliquid_parser),
    ]
    tasks = [asyncio.create_task(job) for job in jobs]
    try:
        await asyncio.gather(*tasks)
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        # Flush anything already queued before shutting down the writer.
        try:
            await asyncio.wait_for(_QUEUE.join(), timeout=3)
        except asyncio.TimeoutError:
            pass
        writer.cancel()
        await asyncio.gather(writer, return_exceptions=True)
        if chainlink_added:
            chainlink_feed.remove_listener(on_chainlink_tick)


def report_text() -> str:
    now = time.time()
    lines = ["📡 BTC RADAR · сбор данных, без сделок", "Источники (цена — mid bid/ask, где доступно):"]
    for name, state in _FEEDS.items():
        if name == "polymarket_chainlink":
            label = "Polymarket Chainlink"
        else:
            label = name.replace("_", " ").title()
        age = f"{now - state.last_rx:.1f} с назад" if state.last_rx else "нет данных"
        price = f"${state.last_price:,.2f}" if state.last_price else "—"
        status = "🟢" if state.connected and state.last_rx and now - state.last_rx < 15 else ("🟡" if state.connected else "🔴")
        lines.append(f"{status} {label}: {price} · {age} · тиков {state.updates} · реконнектов {state.reconnects}")
        if state.last_error:
            lines.append(f"   ⚠️ {state.last_error[:120]}")
    try:
        conn = _db()
        rows = conn.execute("""SELECT source, COUNT(*), MAX(recv_ts), AVG(price)
                               FROM radar_ticks WHERE recv_ts >= ? GROUP BY source ORDER BY source""",
                            (now - 3600,)).fetchall()
        conn.close()
        lines += ["", "За последний час (по сохранённым тикам):"]
        if not rows:
            lines.append("Пока нет сохранённых тиков — подожди 1–2 минуты.")
        for source, count, last_ts, avg_price in rows:
            lines.append(f"• {source}: {count:,} обновлений; средняя цена ${avg_price:,.2f}")
    except Exception as exc:  # noqa: BLE001
        lines.append(f"База радара: {exc}")
    lines += ["", "Важно: это первичный сбор. Скорость определим после накопления данных;" 
              " разные котировки BTCUSDT/BTCUSD нельзя сравнивать как абсолютно одинаковые."]
    return "\n".join(lines)
