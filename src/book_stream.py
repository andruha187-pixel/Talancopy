"""
Живой стакан Polymarket по WebSocket.

Токены рынка подписываем заранее — 🔁 запись окон находит рынок следующего
окна за полторы минуты до старта, — и держим соединение открытым: к моменту
входа цена уже лежит в памяти, обновлённая пушем с сервера, без REST-запроса
в момент решения.

Мейкер-боту отсюда нужны: лучшие цены и объёмы на уровнях (очередь перед нашей
заявкой) и лента сделок (last_trade_price) — по ней тест решает, исполнилась
бы наша заявка.

Формат сообщений — по официальной документации Polymarket
(wss://ws-subscriptions-clob.polymarket.com/ws/market):
  {"type": "market", "assets_ids": [...], "custom_feature_enabled": true}
  -> event_type: "book" | "price_change" | "tick_size_change" | "last_trade_price"
"""
from __future__ import annotations
import asyncio
import json
import logging
import time

import websockets

log = logging.getLogger("book_stream")

WS_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
MAX_BOOK_AGE_MS = 3000        # старше этого — считаем стакан протухшим, идём в REST
RECONNECT_BACKOFF_SEC = 2

_books: dict[str, dict] = {}
_subscribed: set[str] = set()
_send_queue: asyncio.Queue = asyncio.Queue()
_ws_ready = asyncio.Event()
# Когда токен добавлен в подписку — чтобы сторож мог понять, что данные по
# нему так и не пришли (см. _watchdog).
_subscribed_at: dict[str, int] = {}
# Рынок, который ещё не начался (бот подписывает следующее окно 5m
# заранее): стакана по нему может не быть до старта — сторож до этого момента
# (мс) на такие токены не смотрит, иначе рвал бы сокет всем каждые 30 с.
_watch_after: dict[str, int] = {}
_last_forced_reconnect_ms = 0
WATCHDOG_NO_DATA_MS = 8000        # подписаны столько, а стакана так и нет — переподключаемся
WATCHDOG_MIN_INTERVAL_MS = 30000  # не чаще раза в 30 с
# Кому сообщать об изменении стакана токена: fn(asset_id, recv_ms, server_ms).
# server_ms — поле timestamp сообщения Polymarket (их часы), может быть None.
# Сейчас слушателей нет — крючок оставлен для исследований.
_listeners: list = []
# Кому сообщать о сделке: fn(asset_id, price, size, side, server_ms, recv_ms).
_trade_listeners: list = []


def add_trade_listener(fn) -> None:
    if fn not in _trade_listeners:
        _trade_listeners.append(fn)


def remove_trade_listener(fn) -> None:
    if fn in _trade_listeners:
        _trade_listeners.remove(fn)


def add_listener(fn) -> None:
    if fn not in _listeners:
        _listeners.append(fn)


def remove_listener(fn) -> None:
    if fn in _listeners:
        _listeners.remove(fn)


def _server_ms(msg: dict) -> int | None:
    raw = msg.get("timestamp")
    try:
        ts = int(float(raw))
    except (TypeError, ValueError):
        return None
    if ts <= 0:
        return None
    return ts * 1000 if ts < 10**12 else ts


def now_ms() -> int:
    return int(time.time() * 1000)


def _level_map(levels) -> dict[float, float]:
    out = {}
    for lvl in levels or []:
        try:
            price = float(lvl.get("price"))
            size = float(lvl.get("size"))
        except (TypeError, ValueError, AttributeError):
            continue
        if size > 0:
            out[price] = size
    return out


def _apply_snapshot(asset: str, msg: dict) -> None:
    tick = msg.get("tick_size") or msg.get("tickSize") or _books.get(asset, {}).get("tick_size") or 0.01
    _books[asset] = {
        "bids": _level_map(msg.get("bids")),
        "asks": _level_map(msg.get("asks")),
        "received_ms": now_ms(),
        "tick_size": float(tick),
    }


def _apply_delta(msg: dict) -> list[str]:
    """Применить изменения уровней. Возвращает токены, которых они коснулись."""
    touched: list[str] = []
    for ch in msg.get("price_changes", []):
        asset = str(ch.get("asset_id") or "")
        if not asset:
            continue
        if asset not in touched:
            touched.append(asset)
        book = _books.setdefault(asset, {"bids": {}, "asks": {}, "received_ms": now_ms(), "tick_size": 0.01})
        try:
            price = float(ch.get("price"))
            size = float(ch.get("size"))
        except (TypeError, ValueError):
            continue
        side = str(ch.get("side", "")).upper()
        target = book["bids"] if side == "BUY" else book["asks"]
        if size <= 0:
            target.pop(price, None)
        else:
            target[price] = size
        book["received_ms"] = now_ms()
    return touched


def subscribe(asset_ids: list[str], watch_after_ms: int | None = None) -> None:
    """Идемпотентно добавляем токены в подписку. Реально уходит в сокет,
    когда соединение поднято — если сокета ещё нет, он подхватит при коннекте.
    watch_after_ms — не ждать стакан по этим токенам раньше этого момента
    (рынок следующего окна, подписанный заранее; см. _watchdog)."""
    if watch_after_ms:
        for a in asset_ids:
            if a:
                _watch_after[a] = int(watch_after_ms)
    new_ids = [a for a in asset_ids if a and a not in _subscribed]
    if not new_ids:
        return
    _subscribed.update(new_ids)
    ts = now_ms()
    for a in new_ids:
        _subscribed_at[a] = ts
    # На УЖЕ открытом соединении Polymarket ждёт {"operation": "subscribe"}.
    # Повторное стартовое сообщение {"type": "market", ...} сервер на живом
    # сокете игнорирует — из-за этого после первого окна новые токены вообще
    # не получали стакан, и 28-29.09 бот 100% времени сидел на REST.
    try:
        _send_queue.put_nowait({"operation": "subscribe", "assets_ids": new_ids, "custom_feature_enabled": True})
    except asyncio.QueueFull:
        pass


def unsubscribe(asset_ids: list[str]) -> None:
    """Убираем токены истёкших окон из подписки — без этого _subscribed
    растёт неограниченно (каждое новое окно добавляет токены, старые
    никогда не убирались), и если у Polymarket есть лимит на размер
    подписки, новые токены в какой-то момент перестают получать данные
    вообще (реальный случай на хедж-боте, 2026-09-21: "нет цены в стакане"
    в 75-97% проверок после ~часа работы). Шлём заново ПОЛНЫЙ желаемый
    список — судя по формату протокола, сервер заменяет подписку целиком."""
    removed = [a for a in asset_ids if a in _subscribed]
    if not removed:
        return
    for a in removed:
        _subscribed.discard(a)
        _subscribed_at.pop(a, None)
        _watch_after.pop(a, None)
        _books.pop(a, None)
    try:
        _send_queue.put_nowait({"operation": "unsubscribe", "assets_ids": removed})
    except asyncio.QueueFull:
        pass


def get_book(asset: str) -> dict | None:
    return _books.get(asset)


def best_ask(asset: str) -> float | None:
    b = _books.get(asset)
    if not b or not b.get("asks"):
        return None
    return min(b["asks"])


def best_bid(asset: str) -> float | None:
    b = _books.get(asset)
    if not b or not b.get("bids"):
        return None
    return max(b["bids"])


def without(levels: dict, mine: dict | None) -> dict:
    """Уровни стакана без наших заявок (mine: цена -> акций). Наш объём больше уровня — уровня нет."""
    if not mine:
        return levels
    out = dict(levels)
    for p, sz in mine.items():
        for lp in list(out):
            if abs(lp - p) < 1e-6:
                rest = out[lp] - sz
                if rest > 1e-6:
                    out[lp] = rest
                else:
                    del out[lp]
                break
    return out


def top_of_book(asset: str, minus_bids: dict | None = None, minus_asks: dict | None = None) -> tuple:
    """(лучший бид, объём на нём, лучший аск, объём на нём). None по отсутствующей стороне.
    Один проход по стакану — для записи точки пути (симуляция мейкера хочет и бид, и объёмы).
    minus_bids / minus_asks — наши реальные заявки {цена: акций}: так реал смотрит на стакан без себя."""
    b = _books.get(asset)
    if not b:
        return (None, None, None, None)
    bids = without(b.get("bids") or {}, minus_bids)
    asks = without(b.get("asks") or {}, minus_asks)
    bid = max(bids) if bids else None
    ask = min(asks) if asks else None
    return (bid, bids.get(bid) if bid is not None else None,
            ask, asks.get(ask) if ask is not None else None)


def level_size(asset: str, side: str, price: float) -> float:
    """Объём на уровне цены: side "bid" / "ask". Нет уровня — 0."""
    b = _books.get(asset)
    if not b:
        return 0.0
    levels = b.get("bids" if side == "bid" else "asks") or {}
    for p, sz in levels.items():
        if abs(p - price) < 1e-9:
            return float(sz)
    return 0.0


def ask_size_upto(asset: str, max_price: float) -> float:
    """Сколько акций продают не дороже max_price (продавцы, которые исполнили бы нашу покупку по этой цене)."""
    b = _books.get(asset)
    if not b or not b.get("asks"):
        return 0.0
    return sum(sz for p, sz in b["asks"].items() if p <= max_price + 1e-9)


def ask_liquidity_usdc(asset: str, depth_levels: int = 5) -> float:
    b = _books.get(asset)
    if not b or not b.get("asks"):
        return 0.0
    top = sorted(b["asks"].items())[:depth_levels]
    return sum(price * size for price, size in top)


def ask_liquidity_upto(asset: str, max_price: float) -> float:
    """Сумма price*size по уровням asks не дороже max_price — столько можно
    купить FOK-ордером с этим потолком."""
    b = _books.get(asset)
    if not b or not b.get("asks"):
        return 0.0
    return sum(price * size for price, size in b["asks"].items() if price <= max_price + 1e-9)


def tick_size(asset: str) -> float:
    b = _books.get(asset)
    return float(b["tick_size"]) if b and b.get("tick_size") else 0.01


def is_fresh(asset: str, max_age_ms: int = MAX_BOOK_AGE_MS) -> bool:
    b = _books.get(asset)
    if not b or not b.get("received_ms"):
        return False
    return (now_ms() - b["received_ms"]) <= max_age_ms


async def _sender(ws) -> None:
    while True:
        payload = await _send_queue.get()
        await ws.send(json.dumps(payload))


def _missing_books(ts: int) -> list[str]:
    """Подписанные токены без стакана дольше WATCHDOG_NO_DATA_MS — считая от
    подписки, а у рынка следующего окна — от его старта (_watch_after)."""
    return [a for a in _subscribed if a not in _books
            and ts - max(_subscribed_at.get(a, ts), _watch_after.get(a, 0)) > WATCHDOG_NO_DATA_MS]


async def _watchdog(ws) -> None:
    """Страховка на случай, если сервер всё равно не прислал стакан по новому
    токену: переподключаемся — при коннекте уходит стартовое сообщение с
    ПОЛНЫМ списком подписки, и снапшоты приходят заново."""
    global _last_forced_reconnect_ms
    while True:
        await asyncio.sleep(3)
        ts = now_ms()
        missing = _missing_books(ts)
        if missing and ts - _last_forced_reconnect_ms > WATCHDOG_MIN_INTERVAL_MS:
            _last_forced_reconnect_ms = ts
            log.warning("Нет стакана по %d токенам после подписки — переподключаю WS", len(missing))
            await ws.close()
            return


def _handle_message(msg: dict, recv_ms: int | None = None) -> None:
    """Обработка ОДНОГО объекта сообщения. Вызывается и напрямую (обычный
    dict), и поэлементно, если сервер прислал JSON-массив (см. ниже).
    recv_ms — когда сообщение пришло (наши часы)."""
    event_type = msg.get("event_type")
    touched: list[str] = []
    if event_type == "book":
        asset = str(msg.get("asset_id") or "")
        if asset:
            _apply_snapshot(asset, msg)
            touched = [asset]
    elif event_type == "price_change":
        touched = _apply_delta(msg)
    elif event_type == "tick_size_change":
        asset = str(msg.get("asset_id") or "")
        new_tick = msg.get("new_tick_size")
        if asset in _books and new_tick:
            _books[asset]["tick_size"] = float(new_tick)
    elif event_type == "last_trade_price":
        _handle_trade(msg, recv_ms)
    if touched and _listeners:
        recv = now_ms() if recv_ms is None else recv_ms
        server = _server_ms(msg)
        for asset in touched:
            for fn in _listeners:
                try:
                    fn(asset, recv, server)
                except Exception as exc:  # noqa: BLE001 — слушатель не должен ронять поток
                    log.debug("Слушатель стакана упал: %s", exc)


def _handle_trade(msg: dict, recv_ms: int | None) -> None:
    """Сделка на рынке → слушателям. Цена и объём — как прислал сервер (в единицах этого токена)."""
    asset = str(msg.get("asset_id") or "")
    try:
        price = float(msg.get("price"))
        size = float(msg.get("size"))
    except (TypeError, ValueError):
        return
    if not asset or size <= 0 or not (0 < price < 1):
        return
    recv = now_ms() if recv_ms is None else recv_ms
    server = _server_ms(msg)
    side = str(msg.get("side") or "").upper()
    for fn in list(_trade_listeners):
        try:
            fn(asset, price, size, side, server, recv)
        except Exception as exc:  # noqa: BLE001 — слушатель не должен ронять поток
            log.debug("Слушатель сделок упал: %s", exc)


async def run_forever() -> None:
    """Фоновая задача: держит WS-соединение живым, переподключается при обрыве.
    Запускать один раз при старте бота (main.py). Keepalive — protocol-level
    WS ping/pong (ping_interval/ping_timeout), а не наши собственные текстовые
    сообщения: сервер Polymarket разбирает КАЖДОЕ входящее сообщение в этом
    канале как JSON-запрос на подписку, и любая нестандартная строка (в т.ч.
    наш прежний текстовый "PING") валится с 1008 policy violation."""
    while True:
        try:
            async with websockets.connect(WS_URL, ping_interval=20, ping_timeout=20) as ws:
                log.info("Book stream connected | subscribed=%d", len(_subscribed))
                _ws_ready.set()
                if _subscribed:
                    await ws.send(json.dumps({
                        "type": "market", "assets_ids": list(_subscribed), "custom_feature_enabled": True,
                    }))
                # Сбрасываем таймеры: после реконнекта снапшоты придут заново.
                ts0 = now_ms()
                for a in list(_subscribed):
                    _subscribed_at[a] = ts0
                sender_task = asyncio.create_task(_sender(ws))
                watchdog_task = asyncio.create_task(_watchdog(ws))
                try:
                    async for raw in ws:
                        if not raw or raw == "PONG":
                            continue
                        recv_ms = now_ms()
                        try:
                            parsed = json.loads(raw)
                        except (json.JSONDecodeError, ValueError) as exc:
                            # Одно кривое/пустое сообщение НЕ должно рвать всё
                            # соединение — раньше именно так и происходило:
                            # json.loads("") -> исключение -> вылет из async for
                            # -> полный реконнект каждые несколько секунд, и в
                            # моменты разрыва бот не видел цену вообще.
                            log.debug("Пропускаю нераспарсенное сообщение стакана (%s): %r", exc, raw[:200])
                            continue
                        # Сервер иногда шлёт не один объект, а МАССИВ объектов
                        # разом (например, снапшот сразу по нескольким
                        # подписанным токенам при первом коннекте) — раньше
                        # это валило .get() на list и роняло всё соединение.
                        messages = parsed if isinstance(parsed, list) else [parsed]
                        for msg in messages:
                            if isinstance(msg, dict):
                                _handle_message(msg, recv_ms)
                finally:
                    sender_task.cancel()
                    watchdog_task.cancel()
        except Exception as exc:  # noqa: BLE001
            log.warning("Book stream disconnected (%s), reconnecting in %ss", exc, RECONNECT_BACKOFF_SEC)
            _ws_ready.clear()
            await asyncio.sleep(RECONNECT_BACKOFF_SEC)


async def wait_ready(timeout: float = 5.0) -> bool:
    try:
        await asyncio.wait_for(_ws_ready.wait(), timeout=timeout)
        return True
    except asyncio.TimeoutError:
        return False
