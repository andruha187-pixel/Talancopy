"""
🏁 Гонка потоков: кто раньше всех приносит рывок BTC на наш сервер.

Реальные заявки снайпят на рывках Binance: рывок мы видим через ~0.13 с (сделки спота Binance), а снятие доходит
до биржи ещё через 0.15–0.35 с. Если какой-то поток приносит рывок раньше — защиту ⚡ стоит перевести на него.
Здесь только замер, на заявки не влияет. Потоки:
  spot     — сделки спота Binance (по ним сейчас защита ⚡; приходят из binance_ws);
  spot_bt  — лучшая цена спота Binance (bookTicker, середина);
  fut      — сделки фьючерсов Binance (BTCUSDT, бессрочный);
  fut_bt   — лучшая цена фьючерсов Binance;
  cb       — сделки Coinbase (BTC-USD);
  pm       — середина стакана Polymarket BTC 5m (Up): если она сдвигается раньше, чем до нас доходит Binance,
             значит, другие участники узнают о рывке быстрее нас.
Рывок у потока — цена за последнюю секунду сдвинулась на порог: малый — порог защиты ⚡ варианта реала (у J —
0.05 ATR(1m)), большой — RACE_K_BIG × ATR (у Polymarket — RACE_PM_SMALL / RACE_PM_BIG долей цены). Рывки разных
потоков в одну сторону, пока хоть один поток ещё видит рывок (и не дольше 10 с), — один эпизод; у каждого потока —
время его первого срабатывания по часам нашего сервера (когда пришло сообщение). Эпизоды — в mk_race (📤 race.csv).
"""
from __future__ import annotations
import asyncio
import bisect
import json
import logging
import re
import statistics
import time
from collections import deque
from datetime import datetime

import websockets

from config import settings
from src import atr_feed, book_stream, maker, storage

log = logging.getLogger("race")

FEEDS = ("spot", "spot_bt", "fut", "fut_bt", "cb", "pm")
NAMES = {"spot": "спот Binance, сделки (по ним ⚡)", "spot_bt": "спот Binance, лучшая цена",
         "fut": "фьючерсы Binance, сделки", "fut_bt": "фьючерсы Binance, лучшая цена",
         "cb": "Coinbase, сделки", "pm": "стакан Polymarket BTC 5m"}
TIERS = ("small", "big")
EP_GAP = 1.5            # эпизод закрыт, если 1.5 с ни один поток не видел рывка в эту сторону
EP_MAX = 10.0
WINDOW = 1.0            # рывок — за последнюю секунду
SILENCE_SEC = 30.0      # поток молчит дольше — переподключаемся

_hist: dict = {f: deque() for f in FEEDS}            # (время прихода, цена); d[0] — последняя точка не позже t − 1 с
_lag: dict = {f: deque(maxlen=500) for f in FEEDS}   # приход − время биржи, мс (часы разные — ориентир)
status: dict = {f: {"connected": False, "err": "", "msgs": 0, "last": 0.0} for f in FEEDS}
_open: dict = {}                                     # (порог, сторона) -> эпизод
_done: deque = deque(maxlen=20000)
_thr_cache = {"ts": 0.0, "small": None, "big": None}
_pm = {"wkey": None, "tok": {}, "start": 0.0, "end": 0.0, "retry": 0.0}   # текущее окно BTC 5m; токен -> сторона


def _now() -> float:
    return time.time()


def reset() -> None:
    for f in FEEDS:
        _hist[f].clear()
        _lag[f].clear()
        status[f].update(connected=False, err="", msgs=0, last=0.0)
    _open.clear()
    _done.clear()
    _thr_cache.update(ts=0.0, small=None, big=None)
    _pm.update(wkey=None, tok={}, start=0.0, end=0.0, retry=0.0)


# ------------------------------------------------------------------ рывки ----

def _btc_thresholds(now: float) -> tuple[float | None, float | None]:
    if now - _thr_cache["ts"] > 1.0:
        atr = atr_feed.get("btc", now)
        if atr:
            _thr_cache.update(small=maker.fast_k(maker.live_variant()) * atr, big=float(settings.RACE_K_BIG) * atr)
        else:
            _thr_cache.update(small=None, big=None)
        _thr_cache["ts"] = now
    return _thr_cache["small"], _thr_cache["big"]


def threshold(feed: str, tier: str, now: float) -> float | None:
    if feed == "pm":
        return float(settings.RACE_PM_SMALL if tier == "small" else settings.RACE_PM_BIG)
    small, big = _btc_thresholds(now)
    return small if tier == "small" else big


def on_price(feed: str, t: float, price: float, ev_ms: float | None = None) -> None:
    """Новая цена потока (t — когда пришло сообщение, по нашим часам)."""
    st = status[feed]
    st["msgs"] += 1
    st["last"] = t
    st["connected"] = True
    if ev_ms:
        _lag[feed].append(t * 1000.0 - ev_ms)
    d = _hist[feed]
    d.append((t, price))
    while len(d) > 1 and d[1][0] <= t - WINDOW:
        d.popleft()
    mv = price - d[0][1]
    close_old(t)
    if not mv:
        return
    for tier in TIERS:
        thr = threshold(feed, tier, t)
        if thr and abs(mv) >= thr:
            _detect(tier, 1 if mv > 0 else -1, feed, t)


def _detect(tier: str, sign: int, feed: str, t: float) -> None:
    key = (tier, sign)
    ep = _open.get(key)
    if ep is None:
        _open[key] = {"tier": tier, "dir": sign, "t0": t, "last": t, "t": {feed: t}}
        return
    ep["last"] = t
    ep["t"].setdefault(feed, t)


def close_old(now: float) -> None:
    for key, ep in list(_open.items()):
        if now - ep["last"] > EP_GAP or now - ep["t0"] > EP_MAX:
            _open.pop(key, None)
            _finish(ep)


def _finish(ep: dict) -> None:
    first = min(ep["t"], key=lambda f: ep["t"][f])
    ep["first"] = first
    _done.append(ep)
    try:
        storage.race_episode(ep["t0"], ep["tier"], ep["dir"], first,
                             {f: round((ep["t"][f] - ep["t0"]) * 1000.0, 1) for f in ep["t"]},
                             round(ep["last"] - ep["t0"], 3))
    except Exception as exc:  # noqa: BLE001 — замер не должен ронять бота
        log.warning("🏁 запись эпизода: %s", exc)


# ------------------------------------------------------------ разбор потоков ----

def on_spot(asset: str, price: float, ts: float) -> None:
    """Слушатель binance_ws (сделки спота, по ним сейчас ⚡): ts — время сделки на Binance."""
    if asset == "btc":
        on_price("spot", _now(), float(price), ts * 1000.0)


def handle_binance(raw, feed_trades: str, feed_book: str, now: float | None = None) -> None:
    """Сообщение комбинированного потока Binance (спот или фьючерсы): сделка или лучшая цена."""
    now = _now() if now is None else now
    try:
        msg = json.loads(raw)
    except (TypeError, ValueError):
        return
    data = msg.get("data") if isinstance(msg, dict) and "data" in msg else msg
    if not isinstance(data, dict):
        return
    stream = str(msg.get("stream", "")) if isinstance(msg, dict) else ""
    try:
        if stream.endswith("@aggTrade") or data.get("e") == "aggTrade":
            on_price(feed_trades, now, float(data["p"]), float(data.get("E") or data.get("T") or 0) or None)
        elif stream.endswith("@bookTicker") or data.get("e") == "bookTicker" or ("b" in data and "a" in data):
            mid = (float(data["b"]) + float(data["a"])) / 2.0
            ev = data.get("E") or data.get("T")
            on_price(feed_book, now, mid, float(ev) if ev else None)
    except (KeyError, TypeError, ValueError):
        return


_ISO = re.compile(r"^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d+))?(Z|[+-]\d\d:?\d\d)?$")


def iso_ms(s: str) -> float | None:
    """'2026-12-07T11:00:00.123456789Z' → мс эпохи (дробь режем до мкс)."""
    m = _ISO.match(str(s or "").strip())
    if not m:
        return None
    frac = (m.group(2) or "0")[:6].ljust(6, "0")
    tz = m.group(3) or "Z"
    tz = "+00:00" if tz == "Z" else (tz if ":" in tz else tz[:3] + ":" + tz[3:])
    try:
        return datetime.fromisoformat(f"{m.group(1)}.{frac}{tz}").timestamp() * 1000.0
    except ValueError:
        return None


class FeedError(Exception):
    """Поток ответил ошибкой (например, подписка не принята) — переподключаемся."""


def handle_coinbase(raw, now: float | None = None) -> None:
    """Сделки Coinbase: Exchange (type match) или Advanced Trade (channel market_trades)."""
    now = _now() if now is None else now
    try:
        msg = json.loads(raw)
    except (TypeError, ValueError):
        return
    if not isinstance(msg, dict):
        return
    if msg.get("type") == "error":
        raise FeedError(str(msg.get("message") or "") + " " + str(msg.get("reason") or ""))
    try:
        if msg.get("type") in ("match", "last_match") and msg.get("product_id", "BTC-USD") == "BTC-USD":
            on_price("cb", now, float(msg["price"]), iso_ms(msg.get("time")))
        elif msg.get("channel") == "market_trades":
            last = None
            for ev in msg.get("events") or ():
                for tr in ev.get("trades") or ():
                    if tr.get("product_id", "BTC-USD") == "BTC-USD":
                        last = tr
            if last is not None:
                on_price("cb", now, float(last["price"]), iso_ms(last.get("time")))
    except (KeyError, TypeError, ValueError):
        return


def _pm_token(token: str, now: float) -> str | None:
    """Сторона токена в текущем окне BTC 5m ('Up'/'Down') или None. Окно ищем раз в окно (или раз в секунду, пока
    не нашли), а не на каждое сообщение стакана."""
    if _pm["wkey"] is None or not (_pm["start"] <= now < _pm["end"]):
        if now < _pm["retry"]:
            return None
        _pm["retry"] = now + 1.0
        win = None
        for w in list(maker._wins.values()):
            if w.asset == "btc" and w.tf == "5m" and w.start <= now < w.end:
                win = w
                break
        if win is None:
            _pm["wkey"] = None
            return None
        _pm.update(wkey=(win.asset, win.tf, win.start), tok={v: k for k, v in win.tokens.items()},
                   start=float(win.start), end=float(win.end))
        _hist["pm"].clear()                                     # новое окно — путь цены начинается заново
    return _pm["tok"].get(token)


def on_pm_book(token, recv_ms, _server_ms) -> None:
    now = (recv_ms / 1000.0) if recv_ms else _now()
    side = _pm_token(token, now)
    if side is None:
        return
    bid, _bs, ask, _as = book_stream.top_of_book(token)
    if bid is None or ask is None or ask <= bid:
        return
    mid = (bid + ask) / 2.0
    up = mid if side == "Up" else 1.0 - mid
    on_price("pm", now, round(up, 6), None)


# --------------------------------------------------------------- подключения ----

async def _ws_loop(feed_names: tuple, url: str, on_raw, subscribe: str | None = None) -> None:
    backoff = 2.0
    while True:
        try:
            async with websockets.connect(url, ping_interval=20, ping_timeout=20, max_size=2 ** 22,
                                          open_timeout=10) as ws:
                if subscribe:
                    await ws.send(subscribe)
                for f in feed_names:
                    status[f].update(connected=True, err="")
                backoff = 2.0
                while True:
                    on_raw(await asyncio.wait_for(ws.recv(), timeout=SILENCE_SEC))
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            for f in feed_names:
                status[f].update(connected=False, err=f"{type(exc).__name__}: {exc}"[:150])
        await asyncio.sleep(backoff)
        backoff = min(300.0, backoff * 2)


async def _coinbase_loop() -> None:
    """Coinbase Exchange; не вышло два раза подряд — Advanced Trade (и обратно)."""
    exch = (settings.COINBASE_WS_URL, json.dumps({"type": "subscribe", "product_ids": ["BTC-USD"],
                                                  "channels": ["matches"]}))
    adv = (settings.COINBASE_ADV_WS_URL, json.dumps({"type": "subscribe", "product_ids": ["BTC-USD"],
                                                     "channel": "market_trades"}))
    use, fails, backoff = exch, 0, 2.0
    while True:
        got = status["cb"]["msgs"]
        try:
            async with websockets.connect(use[0], ping_interval=20, ping_timeout=20, max_size=2 ** 22,
                                          open_timeout=10) as ws:
                await ws.send(use[1])
                status["cb"].update(connected=True, err="")
                while True:
                    handle_coinbase(await asyncio.wait_for(ws.recv(), timeout=SILENCE_SEC))
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            status["cb"].update(connected=False, err=f"{type(exc).__name__}: {exc}"[:150])
        if status["cb"]["msgs"] > got:
            fails, backoff = 0, 2.0
        else:
            fails += 1
            if fails >= 2:
                use, fails = (adv if use is exch else exch), 0
        await asyncio.sleep(backoff)
        backoff = min(120.0, backoff * 2)


def load_recent(hours: float = 6.0, now: float | None = None) -> None:
    """Эпизоды последних часов из базы — чтобы 📶 после перезапуска не начинался с нуля."""
    now = _now() if now is None else now
    if _done:
        return
    for r in storage.race_since(now - hours * 3600):
        t0 = float(r["ts"])
        t = {f: t0 + float(r[f]) / 1000.0 for f in FEEDS if r.get(f) is not None}
        if t:
            _done.append({"tier": r["tier"], "dir": int(r["dir"]), "t0": t0, "last": t0 + float(r["dur"] or 0),
                          "t": t, "first": r["first"]})


async def run_forever() -> None:
    if not settings.RACE_ON:
        return
    try:
        load_recent()
    except Exception as exc:  # noqa: BLE001
        log.warning("🏁 эпизоды из базы: %s", exc)
    jobs = [_ws_loop(("fut",), f"{settings.BINANCE_FUT_MARKET_WS_URL}?streams=btcusdt@aggTrade",
                     lambda raw: handle_binance(raw, "fut", "fut_bt"))]
    if settings.RACE_BOOKTICKER:
        jobs.append(_ws_loop(("fut_bt",), f"{settings.BINANCE_FUT_PUBLIC_WS_URL}?streams=btcusdt@bookTicker",
                             lambda raw: handle_binance(raw, "fut", "fut_bt")))
    if settings.RACE_BOOKTICKER:
        jobs.append(_ws_loop(("spot_bt",), f"{settings.BINANCE_WS_URL}?streams=btcusdt@bookTicker",
                             lambda raw: handle_binance(raw, "spot", "spot_bt")))
    jobs.append(_coinbase_loop())
    await asyncio.gather(*jobs)


# --------------------------------------------------------------------- итоги ----

def summary(tier: str = "big", hours: float = 6.0, now: float | None = None) -> dict:
    now = _now() if now is None else now
    eps = [e for e in _done if e["tier"] == tier and now - e["t0"] <= hours * 3600]
    out = {"n": len(eps), "feeds": {}}
    for f in FEEDS:
        got = [e for e in eps if f in e["t"]]
        lead = [(e["t"]["spot"] - e["t"][f]) * 1000.0 for e in got if "spot" in e["t"]]
        out["feeds"][f] = {
            "seen": len(got),
            "first": sum(1 for e in got if e["first"] == f),
            "lead_med": statistics.median(lead) if lead else None,
            "lead_n": len(lead),
        }
    return out


def jump_fills(hours: float = 3.0, now: float | None = None, tier: str = "small") -> tuple[int, dict]:
    """Сколько покупок каждого варианта (BTC 5m) случилось на рывке против своей стороны: от 0.3 с до рывка (по
    споту Binance — когда его видит ⚡) до 2 с после. Так снайперы видны в цифрах."""
    now = _now() if now is None else now
    t0 = now - hours * 3600
    jumps = sorted((e["t"]["spot"], e["dir"]) for e in _done if e["tier"] == tier and e["t0"] >= t0 and "spot" in e["t"])
    times = [j[0] for j in jumps]
    res: dict = {}
    for f in storage.fills_since(t0):
        ts, bad = float(f["ts"]), (-1 if f["side"] == "Up" else 1)
        hit = False
        i = bisect.bisect_left(times, ts - 2.0)
        while i < len(times) and times[i] <= ts + 0.3:
            if jumps[i][1] == bad:
                hit = True
                break
            i += 1
        r = res.setdefault(f["variant"], {"n": 0, "hit": 0, "m30": []})
        r["n"] += 1
        if hit:
            r["hit"] += 1
            if f["mark30"] is not None:
                r["m30"].append(float(f["mark30"]))
    return len(jumps), res


def jump_fills_text(hours: float = 3.0, now: float | None = None) -> str:
    n, res = jump_fills(hours, now)
    if not n or not res:
        return ""
    order = ["R", "S"] + [v for v in maker.VARIANTS if v != "S"]
    parts = []
    for v in order + sorted(set(res) - set(order)):
        r = res.get(v)
        if not r or maker.is_taker(v):          # 🔫 снайперы покупают по ходу рывка — им этот счёт не нужен
            continue
        m = f", через 30 с {statistics.mean(r['m30']) * 100:+.1f}¢" if r["m30"] else ""
        parts.append(f"{v} {r['hit']} из {r['n']}{m}")
    return (f"🎯 Покупки на рывке Binance против своей стороны (BTC 5m, {n} малых рывков за {hours:g} ч): "
            + "; ".join(parts))


def _lag_text(f: str) -> str:
    xs = list(_lag[f])
    return f", опаздывает ~{statistics.median(xs):.0f} мс" if len(xs) >= 20 else ""


def health_text(now: float | None = None) -> str:
    now = _now() if now is None else now
    parts = []
    for f in FEEDS:
        st = status[f]
        if st["msgs"] and now - st["last"] < 30:
            parts.append(f"{NAMES[f]} ✅{_lag_text(f)}")
        elif st["err"]:
            parts.append(f"{NAMES[f]} ❌ {st['err'][:60]}")
        else:
            parts.append(f"{NAMES[f]} ⏳")
    return "Потоки: " + "; ".join(parts)


def text(now: float | None = None, hours: float = 6.0) -> str:
    """🏁 для 📶: кто раньше приносит рывок, на сколько мс раньше спота Binance (по нему сейчас ⚡)."""
    if not settings.RACE_ON:
        return ""
    now = _now() if now is None else now
    lines = []
    for tier, title in (("big", f"большие рывки (≥{settings.RACE_K_BIG:g} ATR за 1 с)"),
                        ("small", "малые (порог ⚡ реала)")):
        s = summary(tier, hours, now)
        if not s["n"]:
            continue
        lines.append(f"🏁 Кто раньше приносит рывок — {title}, {s['n']} за {hours:g} ч:")
        ranked = sorted(FEEDS, key=lambda f: -(s["feeds"][f]["first"]))
        for f in ranked:
            x = s["feeds"][f]
            if not x["seen"]:
                continue
            lm = x["lead_med"]
            if f == "spot":
                rel = "это нынешний сигнал ⚡"
            elif lm is None:
                rel = "со спотом не совпал"
            elif lm >= 0.5:
                rel = f"раньше спота на {lm:.0f} мс"
            elif lm <= -0.5:
                rel = f"позже спота на {-lm:.0f} мс"
            else:
                rel = "одновременно со спотом"
            lines.append(f"  • {NAMES[f]}: первым в {x['first'] * 100 // max(1, s['n'])}%, {rel} "
                         f"(видит {x['seen'] * 100 // max(1, s['n'])}%)")
    if not lines:
        lines.append("🏁 Гонка потоков: рывков пока не было (нужен ATR и хотя бы несколько минут)")
    lines.append(health_text(now))
    try:
        jf = jump_fills_text(now=now)
    except Exception as exc:  # noqa: BLE001
        jf = ""
        log.warning("🎯 покупки на рывках: %s", exc)
    if jf:
        lines.append(jf)
    return "\n".join(lines)
