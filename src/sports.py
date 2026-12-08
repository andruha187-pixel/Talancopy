"""
🏟 Спорт — шаг 1 (v7.2): сбор данных без денег для мейкера на матчах.

Идея мейкера (шаг 2, если данные покажут место): во время матча — покупки «только мейкер» на оба исхода рынка
так, чтобы пара стоила меньше $1. Купить обе стороны по лучшей покупке = 1 − спред (стаканы исходов — зеркала),
исполнились обе — пара стоит ровно $1 при любом результате, заработок = спред. Имеет смысл только там, где биржа
задерживает тейкеров (у рынка secondsDelay / takerDelayMs): тогда после гола мы успеваем снять заявки раньше,
чем задержанный тейкер их заберёт. Где задержки нет — мейкера «съедают» те, кто видит матч быстрее.

Что собираем (ничего не покупаем):
  - поток спортивных событий Polymarket (счёт, период, время, идёт / закончился) — какие матчи идут. Основной
    путь — SDK (публичный клиент, ключ не нужен), запасной — прямой сокет sports-api (если SDK не поднялся);
  - рынки идущих матчей из Gamma (по слагу матча, запасной путь — по id матча): задержка тейкера, шаг цены, объём;
  - стакан и сделки этих рынков (общий сокет book_stream): раз в SPORT_SNAP_SEC с — лучшие цены и объёмы обеих
    сторон (одинаковые подряд не пишем, но не реже раза в минуту); все сделки;
  - 🎯 смена счёта: каждое изменение лучших цен за RING_SEC с ДО события (держим в памяти) и BURST_SEC с ПОСЛЕ —
    чтобы увидеть, кто раньше: поток счёта или движение стакана (успел бы мейкер снять заявки или нет).
Выгрузка — sp_markets / sp_snap / sp_trades / sp_events / sp_ticks в 📤, сводка — кнопка 🏟 Спорт.
"""
from __future__ import annotations
import asyncio
import contextlib
import json
import logging
import statistics
import time
from collections import Counter, deque

import httpx
import websockets

from config import settings
from src import book_stream, market_discovery, pm_client, runtime_state as rt, speed, storage

log = logging.getLogger("sports")

SPORTS_WS_URL = "wss://sports-api.polymarket.com/ws"

games: dict = {}                 # ключ матча (слаг; без слага — "id<gameId>") → последнее событие
markets: dict = {}               # id рынка → {game, league, question, mtype, tokens, delay_ms, tick, volume, ...}
token_map: dict = {}             # токен → (id рынка, 0 — первый исход / 1 — второй)
_pending: dict = {}              # матч → лига: рынки этого матча ищем прямо сейчас
_retry: dict = {}                # матч → когда искать снова (не нашли / ошибка)
not_found: deque = deque(maxlen=50)     # матчи, для которых рынков не нашлось
_trade_buf: list = []
_tick_buf: list = []             # 🎯 изменения лучших цен вокруг смены счёта → sp_ticks
_ring: dict = {}                 # id рынка → deque последних изменений лучших цен (вдруг сейчас будет гол)
_last_top: dict = {}             # id рынка → (bid, ask, bsz, asz) последнего изменения
_last_snap: dict = {}            # id рынка → (цены и объёмы, ts) последнего записанного снимка
_burst_until: dict = {}          # матч → до какого времени пишем каждое изменение стакана
_burst_start: dict = {}          # матч → когда начали последнюю запись 🎯
_spreads: dict = {}              # id рынка → deque((ts, спред первого исхода)) за час — для сводки
_trades_ts: dict = {}            # id рынка → deque(ts сделок) за час
_scores: deque = deque(maxlen=500)      # (ts, матч) — когда менялся счёт
stream = {"state": "", "events": 0, "err": "", "since": 0.0, "via": ""}
counters = {"snaps": 0, "trades": 0, "events": 0, "ticks": 0, "bursts": 0, "by_id": 0}
_tasks: set = set()
_stream_task = None
_sdk = {"ok": True}              # False — SDK без потока спорта (старая версия): только прямой сокет
RETRY_SEC = 300.0
STALE_SEC = 3 * 3600.0           # матч без событий столько — считаем закончившимся (поток мог не сообщить)
HOUR = 3600.0
RING_SEC = 60.0                  # 🎯 сколько секунд стакана ДО смены счёта сохраняем
BURST_SEC = 90.0                 # 🎯 и сколько ПОСЛЕ
BURST_GAP_SEC = 300.0            # 🎯 новая запись по матчу — не чаще (в баскетболе счёт меняется каждые полминуты)
RING_N = 3000
SNAP_HEARTBEAT_SEC = 60.0        # одинаковый снимок всё равно пишем раз в минуту
IDLE_SEC = 30.0                  # прямой сокет: сервер шлёт "ping" каждые 5 с — 30 с тишины = обрыв (как в SDK)
WAIT_ERR_SEC, WAIT_OK_SEC, WAIT_OFF_SEC = 15.0, 1.0, 5.0     # пауза перед переподключением: после ошибки / так / выкл
NEVER_MS = 10 * 365 * 86400 * 1000      # сторож book_stream не ждёт стакан рынков матчей (не рвёт общий сокет)


def _now() -> float:
    return time.time()


def reset() -> None:
    """Для тестов."""
    for d in (games, markets, token_map, _pending, _retry, _spreads, _trades_ts, _ring, _last_top, _last_snap,
              _burst_until, _burst_start):
        d.clear()
    not_found.clear()
    _trade_buf.clear()
    _tick_buf.clear()
    _scores.clear()
    stream.update(state="", events=0, err="", since=0.0, via="")
    counters.update(snaps=0, trades=0, events=0, ticks=0, bursts=0, by_id=0)
    _sdk["ok"] = True
    speed.foreign.clear()


def _missed(game: str) -> None:
    """Рынков матча не нашли — запомнить (без повторов) и искать снова через RETRY_SEC."""
    if game not in not_found:
        not_found.append(game)
    _retry[game] = _now() + RETRY_SEC


def _spawn(coro) -> None:
    try:
        t = asyncio.get_running_loop().create_task(coro)
    except RuntimeError:
        coro.close()                                # нет цикла событий (тесты) — не оставляем висячую корутину
        raise
    _tasks.add(t)
    t.add_done_callback(_tasks.discard)


def _f(obj, *names, default=None):
    for n in names:
        v = pm_client.field(obj, n)
        if v is not None:
            return v
    return default


def _num(v) -> float | None:
    try:
        return None if v is None or v == "" else float(v)
    except (TypeError, ValueError):
        return None


def _list(v) -> list:
    if isinstance(v, str):
        try:
            v = json.loads(v)
        except ValueError:
            return []
    return list(v or [])


# --------------------------------------------------------------- события ----

def on_sport_event(ev, now: float | None = None) -> None:
    """Событие потока спорта: обновить матч; идёт — найти и начать слушать его рынки; закончился — перестать.
    Событие — объект SDK (payload.slug, league_abbreviation …) или словарь прямого сокета (slug, leagueAbbreviation …)."""
    now = _now() if now is None else now
    p = pm_client.field(ev, "payload", ev)
    slug = str(_f(p, "slug", default="") or "")
    gid = _f(p, "game_id", "gameId")
    gid = "" if gid in (None, "") else str(gid)
    key = slug or (f"id{gid}" if gid else "")
    if not key:
        return
    stream["events"] += 1
    counters["events"] += 1
    league = str(_f(p, "league_abbreviation", "leagueAbbreviation", default="") or "").lower()
    cur = dict(league=league, status=str(_f(p, "status", default="") or ""), live=bool(_f(p, "live", default=False)),
               ended=bool(_f(p, "ended", default=False)), score=str(_f(p, "score", default="") or ""),
               period=str(_f(p, "period", default="") or ""), elapsed=str(_f(p, "elapsed", default="") or ""),
               home=str(_f(p, "home_team", "homeTeam", default="") or ""),
               away=str(_f(p, "away_team", "awayTeam", default="") or ""), slug=slug, gid=gid, ts=now)
    old = games.get(key)
    games[key] = cur
    keys = ("score", "period", "status", "live", "ended")
    if old is None or any(old.get(k) != cur[k] for k in keys):          # в базу — только перемены (не каждую секунду)
        storage.sp_event(now, key, league, cur["status"], cur["live"], cur["ended"], cur["score"], cur["period"],
                         cur["elapsed"])
        if old is not None and old.get("score") != cur["score"]:
            _scores.append((now, key))
            _on_score(key, now)
    if cur["ended"]:
        untrack_game(key)
        return
    if cur["live"] and rt.get("sport_on") and key not in _pending and not _tracked(key) \
            and _retry.get(key, 0.0) <= now and len(markets) < int(settings.SPORT_MAX_MARKETS) \
            and _league_games(league) < int(settings.SPORT_PER_LEAGUE):
        _pending[key] = league
        try:
            _spawn(track_game(key, league, slug, gid))
        except RuntimeError:                        # нет цикла событий (тесты)
            _pending.pop(key, None)


def _tracked(game: str) -> bool:
    return any(m["game"] == game for m in markets.values())


def _league_games(league: str) -> int:
    """Сколько матчей лиги уже слушаем (или ищем их рынки) — чтобы одна лига не заняла все места."""
    on = {m["game"] for m in markets.values() if m["league"] == league}
    return len(on) + sum(1 for g, lg in _pending.items() if lg == league and g not in on)


def _on_score(game: str, now: float) -> None:
    """🎯 Счёт изменился: сохранить, что было со стаканом за RING_SEC с до этого, и писать каждое изменение ещё
    BURST_SEC с. По одному матчу — не чаще раза в BURST_GAP_SEC (идущая запись при этом не обрывается)."""
    mids = [mid for mid, m in markets.items() if m["game"] == game]
    if not mids or _burst_until.get(game, 0.0) >= now or now - _burst_start.get(game, -1e18) < BURST_GAP_SEC:
        return
    counters["bursts"] += 1
    _burst_start[game] = now
    _burst_until[game] = now + BURST_SEC
    for mid in mids:
        ring = _ring.pop(mid, None)
        if ring:
            _tick_buf.extend(r for r in ring if r[0] >= now - RING_SEC)


# ----------------------------------------------------------------- рынки ----

def pick_markets(event: dict, limit: int) -> list[dict]:
    """Рынки матча, которые стоит слушать: открытые, со стаканом, два исхода; сначала «кто победит», потом по объёму."""
    out = []
    for m in event.get("markets") or []:
        if m.get("closed") or m.get("active") is False or m.get("acceptingOrders") is False \
                or m.get("enableOrderBook") is False:
            continue
        toks = [str(t) for t in _list(m.get("clobTokenIds"))]
        if len(toks) != 2 or toks[0] == toks[1]:
            continue
        vol = _num(m.get("volumeNum")) or _num(m.get("volume")) or 0.0
        if vol < float(settings.SPORT_MIN_VOLUME):
            continue
        sec = _num(m.get("secondsDelay"))
        ms = _num(m.get("takerDelayMs"))
        out.append(dict(id=str(m.get("conditionId") or m.get("id") or toks[0]), question=str(m.get("question") or ""),
                        mtype=str(m.get("sportsMarketType") or ""), outcomes=_list(m.get("outcomes")), tokens=toks,
                        delay_ms=ms if ms is not None else (sec * 1000.0 if sec is not None else None),
                        sec_delay=sec, tick=_num(m.get("orderPriceMinTickSize")), volume=vol,
                        liquidity=_num(m.get("liquidityNum")) or _num(m.get("liquidity")),
                        start=str(m.get("gameStartTime") or event.get("startTime") or "")))
    out.sort(key=lambda x: (x["mtype"] != "moneyline", -x["volume"]))
    return out[:max(0, limit)]


async def _fetch_event_by_game(gid: str) -> dict | None:
    """Запасной путь: событие Gamma по id матча (/events/keyset?game_id=…) — если по слагу не нашлось.
    Берём только событие, у которого id матча действительно наш (на случай, если фильтр не сработает)."""
    async with httpx.AsyncClient(timeout=10) as client:
        resp = await client.get(f"{settings.GAMMA_HOST}/events/keyset", params={"game_id": gid, "limit": 5})
        resp.raise_for_status()
        data = resp.json()
    evs = data.get("events") if isinstance(data, dict) else data
    for e in evs or []:
        if not isinstance(e, dict):
            continue
        if str(e.get("gameId") or "") == gid or any(str(m.get("gameId") or "") == gid
                                                    for m in e.get("markets") or [] if isinstance(m, dict)):
            return e
    return None


async def track_game(game: str, league: str, slug: str = "", gid: str = "") -> None:
    """Найти рынки идущего матча в Gamma (по слагу, запасной путь — по id матча) и подписаться на их стаканы."""
    try:
        ev = None
        if slug:
            try:
                ev = await market_discovery._fetch_event_by_slug(slug)
            except Exception as exc:  # noqa: BLE001 — попробуем по id матча
                log.info("🏟 матч %s по слагу: %s", slug, exc)
        if not ev and gid:
            ev = await _fetch_event_by_game(gid)
            if ev:
                counters["by_id"] += 1
        if not ev:
            _missed(game)
            return
        g = games.get(game)
        if g is None or g["ended"] or not rt.get("sport_on"):      # пока искали, матч закончился / сбор выключили
            return
        room = int(settings.SPORT_MAX_MARKETS) - len(markets)
        never = int((_now() * 1000) + NEVER_MS)
        for m in pick_markets(ev, min(int(settings.SPORT_PER_GAME), room)):
            if m["id"] in markets:
                continue
            m.update(game=game, league=league, added=_now())
            markets[m["id"]] = m
            token_map[m["tokens"][0]] = (m["id"], 0)
            token_map[m["tokens"][1]] = (m["id"], 1)
            speed.foreign.update(m["tokens"])                       # 📶 замер скорости — только по крипте
            book_stream.subscribe(m["tokens"], watch_after_ms=never)
            storage.sp_market(dict(id=m["id"], ts=_now(), game=game, league=league, question=m["question"],
                                   mtype=m["mtype"], outcomes=json.dumps(m["outcomes"], ensure_ascii=False),
                                   tok_a=m["tokens"][0], tok_b=m["tokens"][1], delay_ms=m["delay_ms"],
                                   sec_delay=m["sec_delay"], tick=m["tick"], volume=m["volume"],
                                   liquidity=m["liquidity"], start=m["start"]))
        if not _tracked(game):
            _missed(game)
    except Exception as exc:  # noqa: BLE001
        log.warning("🏟 рынки матча %s: %s", game, exc)
        _retry[game] = _now() + RETRY_SEC
    finally:
        _pending.pop(game, None)


def untrack_game(game: str) -> None:
    for mid in [k for k, m in markets.items() if m["game"] == game]:
        m = markets.pop(mid)
        for t in m["tokens"]:
            token_map.pop(t, None)
            speed.foreign.discard(t)
        book_stream.unsubscribe(m["tokens"])
        for d in (_ring, _last_top, _last_snap, _spreads, _trades_ts):
            d.pop(mid, None)
    _burst_until.pop(game, None)
    _burst_start.pop(game, None)


# --------------------------------------------------------- стакан и сделки ----

def on_book(asset, recv_ms=None, server_ms=None) -> None:
    """Стакан рынка матча изменился (общий сокет book_stream): запомнить новые лучшие цены первого исхода
    (стаканы исходов — зеркала). Обычно — в кольцо в памяти, во время 🎯 после смены счёта — сразу в запись."""
    t = token_map.get(asset)
    if t is None:
        return
    m = markets.get(t[0])
    if m is None:
        return
    bid, bsz, ask, asz = book_stream.top_of_book(m["tokens"][0])
    top = (bid, ask, bsz, asz)
    if _last_top.get(t[0]) == top:
        return
    _last_top[t[0]] = top
    ts = (recv_ms / 1000.0) if recv_ms else _now()
    row = (round(ts, 3), t[0], bid, ask, bsz, asz, server_ms)
    if _burst_until.get(m["game"], 0.0) >= ts:
        _tick_buf.append(row)
        return
    ring = _ring.setdefault(t[0], deque(maxlen=RING_N))
    ring.append(row)
    while ring and ring[0][0] < ts - RING_SEC:                    # в памяти — только последняя минута
        ring.popleft()


def on_trade(asset_id, price, size, side, server_ms, recv_ms) -> None:
    """Сделка (общий сокет book_stream): если это рынок матча — в буфер (в базу — пачкой раз в SPORT_SNAP_SEC)."""
    m = token_map.get(asset_id)
    if m is None:
        return
    ts = (recv_ms / 1000.0) if recv_ms else _now()
    _trade_buf.append((ts, m[0], m[1], float(price), float(size), str(side or ""), server_ms))
    _trades_ts.setdefault(m[0], deque(maxlen=20000)).append(ts)
    counters["trades"] += 1


def snapshot(now: float) -> int:
    """Снимок стаканов всех рынков матчей + сброс накопленных сделок и 🎯. Возвращает число записанных снимков
    (одинаковый подряд не пишем, но не реже раза в SNAP_HEARTBEAT_SEC)."""
    rows = []
    now_ms = now * 1000.0
    for mid, m in markets.items():
        a, b = m["tokens"]
        ba, bsa, aa, asa = book_stream.top_of_book(a)
        bb, bsb, ab, asb = book_stream.top_of_book(b)
        if ba is None and aa is None and bb is None and ab is None:
            continue
        if ba is not None and aa is not None:
            _spreads.setdefault(mid, deque(maxlen=int(HOUR / max(1.0, float(settings.SPORT_SNAP_SEC))) + 5)).append(
                (now, aa - ba))
        vals = (ba, aa, bb, ab, bsa, asa, bsb, asb)
        last = _last_snap.get(mid)
        if last is not None and last[0] == vals and now - last[1] < SNAP_HEARTBEAT_SEC:
            continue
        _last_snap[mid] = (vals, now)
        book = book_stream.get_book(a) or {}
        age = now_ms - float(book.get("received_ms") or now_ms)
        rows.append((now, mid, ba, aa, bb, ab, bsa, asa, bsb, asb, round(age, 1)))
    storage.sp_snaps(rows)
    if _trade_buf:
        buf = list(_trade_buf)
        _trade_buf.clear()
        storage.sp_trades(buf)
    if _tick_buf:
        buf = list(_tick_buf)
        _tick_buf.clear()
        storage.sp_ticks(buf)
        counters["ticks"] += len(buf)
    counters["snaps"] += len(rows)
    return len(rows)


def housekeeping(now: float) -> None:
    """Матчи без событий дольше STALE_SEC — закончились (поток мог не сообщить)."""
    for game, g in list(games.items()):
        if now - g["ts"] > STALE_SEC:
            untrack_game(game)
            games.pop(game, None)
    for game in [s for s, t in _retry.items() if t < now - HOUR]:
        _retry.pop(game, None)
    for game in [g for g, t in _burst_until.items() if t < now]:
        _burst_until.pop(game, None)
    for game in [g for g, t in _burst_start.items() if t < now - BURST_GAP_SEC]:
        _burst_start.pop(game, None)


# ---------------------------------------------------------------- потоки ----

def _handle(ev) -> None:
    try:
        on_sport_event(ev)
    except Exception as exc:  # noqa: BLE001 — одно кривое событие не рвёт поток
        log.warning("🏟 событие: %s", exc)


async def _stream_sdk() -> None:
    """Поток спорта через SDK: публичный клиент (ключ не нужен), сердцебиение и переподключение — внутри SDK."""
    try:
        from polymarket import AsyncPublicClient
        from polymarket.streams import SportsSpec
    except ImportError:
        _sdk["ok"] = False
        raise
    client = AsyncPublicClient()
    try:
        handle = await client.subscribe(SportsSpec())
        stream.update(state="✅", since=_now(), err="", via="SDK")
        try:
            dead = 0
            while rt.get("sport_on"):
                try:
                    ev = await asyncio.wait_for(handle.__anext__(), timeout=IDLE_SEC)
                except asyncio.TimeoutError:
                    mgr = getattr(client, "_sports_manager", None)       # тишина: матчей нет или сокет умер?
                    dead = dead + 1 if mgr is not None and getattr(mgr, "is_open", True) is False else 0
                    if dead >= 3:
                        raise ConnectionError("сокет спорта закрыт и не поднимается")
                    continue
                except StopAsyncIteration:
                    return
                dead = 0
                _handle(ev)
        finally:
            with contextlib.suppress(Exception):
                await handle.close()
    finally:
        with contextlib.suppress(Exception):
            await client.close()


def _raw_items(raw) -> list:
    """Сообщение прямого сокета → ["ping"] или список событий-словарей."""
    if isinstance(raw, (bytes, bytearray)):
        raw = raw.decode("utf-8", "replace")
    s = str(raw or "").strip()
    if not s:
        return []
    if s.lower() == "ping":
        return ["ping"]
    try:
        data = json.loads(s)
    except ValueError:
        return []
    return [d for d in (data if isinstance(data, list) else [data]) if isinstance(d, dict)]


async def _stream_raw() -> None:
    """Запасной путь: прямой сокет sports-api (без подписки — сервер сразу шлёт все матчи; на "ping" — "pong")."""
    async with websockets.connect(SPORTS_WS_URL, ping_interval=None, open_timeout=15, close_timeout=5,
                                  max_size=2 ** 22) as ws:
        stream.update(state="✅", since=_now(), err="", via="WS")
        while rt.get("sport_on"):
            raw = await asyncio.wait_for(ws.recv(), timeout=IDLE_SEC)
            for item in _raw_items(raw):
                if item == "ping":
                    await ws.send("pong")
                else:
                    _handle(item)


def _next_via(via: str, exc: BaseException | None) -> str:
    """Каким путём подключаться после ошибки: SDK ↔ прямой сокет по очереди; SDK без потока спорта — только сокет."""
    if not _sdk["ok"]:
        return "ws"
    if exc is None:
        return via
    return "ws" if via == "sdk" else "sdk"


async def stream_forever() -> None:
    via = "sdk"
    while True:
        if not rt.get("sport_on"):
            stream["state"] = ""
            await asyncio.sleep(WAIT_OFF_SEC)
            continue
        err = None
        name = "SDK" if via == "sdk" and _sdk["ok"] else "WS"
        try:
            await (_stream_sdk() if name == "SDK" else _stream_raw())
            if rt.get("sport_on"):
                stream.update(state="⚠️", err="поток закрылся — переподключаюсь")
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            err = exc
            stream.update(state="⚠️", err=f"{name}: {type(exc).__name__}: {exc}"[:200])
            log.warning("🏟 поток спорта (%s): %s", name, exc)
        via = _next_via(via, err)
        await asyncio.sleep(WAIT_ERR_SEC if stream["state"] == "⚠️" else WAIT_OK_SEC)


async def run_forever() -> None:
    global _stream_task
    if _stream_task is None or _stream_task.done():
        _stream_task = asyncio.get_running_loop().create_task(stream_forever())
    last_house = 0.0
    while True:
        await asyncio.sleep(float(settings.SPORT_SNAP_SEC))
        now = _now()
        try:
            if not rt.get("sport_on"):
                for game in list({m["game"] for m in markets.values()}):
                    untrack_game(game)
                continue
            snapshot(now)
            if now - last_house >= 60:
                last_house = now
                housekeeping(now)
        except Exception as exc:  # noqa: BLE001
            log.warning("🏟 снимок: %s", exc)


# ---------------------------------------------------------------- сводка ----

def _league_rows(now: float) -> list[str]:
    by: dict = {}
    for mid, m in markets.items():
        b = by.setdefault(m["league"] or "?", {"n": 0, "delay": [], "spr": [], "tr": 0})
        b["n"] += 1
        b["delay"].append(m["delay_ms"])
        b["spr"] += [s for t, s in _spreads.get(mid, ()) if now - t <= HOUR]
        b["tr"] += sum(1 for t in _trades_ts.get(mid, ()) if now - t <= HOUR)
    out = []
    for lg, b in sorted(by.items(), key=lambda kv: -kv[1]["n"]):
        ds = sorted({d for d in b["delay"] if d is not None})
        dl = ("задержка " + "/".join(f"{d / 1000:g} с" for d in ds)) if any(ds) else (
            "задержки нет" if ds else "задержка неизвестна")
        sp = (f"спред медиана {statistics.median(b['spr']) * 100:.1f}¢, ≥2¢ — "
              f"{sum(1 for x in b['spr'] if x >= 0.0199) * 100 / len(b['spr']):.0f}% времени") if b["spr"] else "спред —"
        out.append(f"  {lg.upper()}: рынков {b['n']}, {dl}, {sp}, сделок за час {b['tr']}")
    return out


def text(now: float | None = None) -> str:
    now = _now() if now is None else now
    on = rt.get("sport_on")
    live = Counter((g["league"] or "?").upper() for g in games.values() if g["live"] and not g["ended"])
    lines = [f"🏟 Спорт — сбор данных для мейкера (без денег): {'✅ идёт' if on else '⏸ выключен'}"]
    if stream["state"] == "⚠️":
        lines.append(f"Поток матчей: ⚠️ {stream['err']}")
    elif on and not stream["state"]:
        lines.append("Поток матчей: подключаюсь…")
    elif on:
        lines.append(f"Поток матчей: ✅ ({stream['via']}), событий {stream['events']}")
    lines.append(f"Матчей в потоке: {len(games)}, идут сейчас: {sum(live.values())}; рынков слушаю: {len(markets)} "
                 f"(не больше {int(settings.SPORT_MAX_MARKETS)}, до {int(settings.SPORT_PER_GAME)} на матч, "
                 f"до {int(settings.SPORT_PER_LEAGUE)} матчей на лигу)")
    if live:
        lines.append("Идут по лигам: " + ", ".join(f"{lg} {n}" for lg, n in live.most_common(10)))
    dl = [m["delay_ms"] for m in markets.values()]
    if markets:
        withd = sum(1 for d in dl if d)
        lines.append(f"Задержка тейкера: есть у {withd} из {len(markets)} рынков, нет у "
                     f"{sum(1 for d in dl if d == 0)}, неизвестно у {sum(1 for d in dl if d is None)}")
        lines += ["Слушаю (за час):"] + _league_rows(now)
    goals = sum(1 for t, _g in _scores if now - t <= HOUR)
    lines.append(f"Счёт менялся за час: {goals} раз; 🎯 записано смен счёта со стаканом вокруг: {counters['bursts']}")
    lines.append(f"С запуска: снимков {counters['snaps']}, сделок {counters['trades']}, 🎯 изменений {counters['ticks']}")
    if not_found:
        lines.append(f"Не нашёл рынков у {len(not_found)} матчей (пример: {not_found[-1]})")
    lines += ["", "Шаг 1: только смотрим. Ищем лиги, где у тейкеров есть задержка, а спред хотя бы 2¢ — там у "
                  "мейкера есть шанс собрать пару дешевле $1. Через сутки пришли 📤."]
    return "\n".join(lines)
