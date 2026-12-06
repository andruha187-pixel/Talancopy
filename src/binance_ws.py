"""
Быстрая цена монет с Binance (WebSocket aggTrade) — для 🛡 защиты от рывков.

Быстрые боты на Polymarket забирают чужие заявки, когда цена на Binance уже
дёрнулась, а заявка ещё стоит по старой цене. Поэтому мейкер следит за
Binance (обновление — каждые миллисекунды) и снимает заявки при резком ходе.
Нет Binance (сеть, регион) — защита берёт цену Chainlink (раз в ~1 с).
"""
from __future__ import annotations
import asyncio
import json
import logging
import time
from collections import deque

import websockets

from config import settings
from src import binance_feed

log = logging.getLogger("binance_ws")

HISTORY_SEC = 120.0
_hist: dict[str, deque] = {}          # монета -> deque[(время, цена)]
_sym2asset: dict[str, str] = {}
_listeners: list = []           # fn(asset, price, ts) — на каждую сделку Binance (быстрая защита мейкера)
status = {"connected": False, "last_error": "", "messages": 0, "last_rx": 0.0}


def _now() -> float:
    return time.time()


def put(asset: str, price: float, ts: float | None = None) -> None:
    ts = _now() if ts is None else ts
    d = _hist.setdefault(asset, deque())
    d.append((ts, float(price)))
    while d and d[0][0] < ts - HISTORY_SEC:
        d.popleft()


def latest(asset: str) -> tuple[float | None, float | None]:
    """(цена, сколько секунд назад) или (None, None)."""
    d = _hist.get(asset)
    if not d:
        return None, None
    ts, p = d[-1]
    return p, max(0.0, _now() - ts)


def move(asset: str, window_sec: float, now: float | None = None) -> float | None:
    """Размах цены (max − min) за последние window_sec секунд. Нет свежих данных — None."""
    now = _now() if now is None else now
    d = _hist.get(asset)
    if not d or d[-1][0] < now - max(2.0, window_sec):
        return None
    lo = hi = None
    for ts, p in reversed(d):
        if ts < now - window_sec:
            break
        lo = p if lo is None else min(lo, p)
        hi = p if hi is None else max(hi, p)
    if lo is None:
        return None
    return hi - lo


def price_ago(asset: str, sec: float, now: float | None = None) -> float | None:
    """Цена sec секунд назад: последняя сделка не позже now − sec (если не слишком старая), иначе самая ранняя
    сделка внутри окна. Нет данных — None."""
    now = _now() if now is None else now
    d = _hist.get(asset)
    if not d:
        return None
    edge = now - sec
    earliest = None
    for ts, p in reversed(d):
        if ts > now:
            continue
        if ts <= edge:
            return p if ts >= edge - max(2.0, sec) else earliest
        earliest = p
    return earliest


def change(asset: str, sec: float, now: float | None = None) -> float | None:
    """Изменение цены за последние sec секунд (+ — вверх). Нет свежих данных — None."""
    now = _now() if now is None else now
    d = _hist.get(asset)
    if not d or d[-1][0] < now - 2.0:
        return None
    p0 = price_ago(asset, sec, now)
    return None if p0 is None else d[-1][1] - p0


def add_listener(fn) -> None:
    if fn not in _listeners:
        _listeners.append(fn)


def reset() -> None:
    _hist.clear()


def _stream_url(assets) -> str:
    streams = []
    for a in assets:
        sym = binance_feed.symbol_for(a).lower()
        _sym2asset[sym.upper()] = a
        streams.append(f"{sym}@aggTrade")
    return f"{settings.BINANCE_WS_URL}?streams={'/'.join(streams)}"


def handle(raw) -> None:
    try:
        msg = json.loads(raw)
    except (TypeError, ValueError):
        return
    data = msg.get("data") if isinstance(msg, dict) else None
    if not isinstance(data, dict):
        return
    asset = _sym2asset.get(str(data.get("s", "")).upper())
    try:
        price = float(data.get("p"))
        ts = float(data.get("T")) / 1000.0
    except (TypeError, ValueError):
        return
    if asset and price > 0:
        put(asset, price, ts)
        status["messages"] += 1
        status["last_rx"] = _now()
        for fn in list(_listeners):
            try:
                fn(asset, price, ts)
            except Exception:  # noqa: BLE001 — слушатель не должен ронять поток
                pass


async def run_forever() -> None:
    backoff = 2.0
    while True:
        assets = [a.lower() for a in settings.ASSETS]
        try:
            async with websockets.connect(_stream_url(assets), ping_interval=20, ping_timeout=20,
                                          max_size=2 ** 20, open_timeout=10) as ws:
                status["connected"] = True
                status["last_error"] = ""
                log.info("Binance WS подключён (%d монет)", len(assets))
                backoff = 2.0
                async for raw in ws:
                    handle(raw)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            status["last_error"] = f"{type(exc).__name__}: {exc}"[:200]
            log.warning("Binance WS оборвался (%s), переподключаюсь через %.0f с", status["last_error"], backoff)
        finally:
            status["connected"] = False
        await asyncio.sleep(backoff)
        backoff = min(300.0, backoff * 2)


def status_line() -> str:
    if status["connected"] and _now() - status["last_rx"] < 30:
        return "⚡ Binance: ✅"
    if status["last_error"]:
        return f"⚡ Binance: ❌ ({status['last_error'][:80]}) — защита по цене Chainlink"
    return "⚡ Binance: ⏳ подключаюсь"
