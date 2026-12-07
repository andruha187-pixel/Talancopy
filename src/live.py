"""
💰 Реальные заявки мейкера. По умолчанию ВЫКЛЮЧЕНО — включается кнопкой 💰 в Telegram.

Повторяет решения ОДНОГО варианта теста (live_variant: C, E, F или A) на выбранных рынках
(live_markets, например btc:5m), но настоящими лимитными заявками «только мейкер» (post-only):
заявку, которая пересекла бы стакан, биржа отклоняет — по рынку бот не покупает никогда.
Цена, окно котирования, 🛡 защита и пауза после исполнения — те же, что у варианта в тесте.

Безопасность:
  - размер — минимум (5 акций), лимиты: акций на сторону и $ на окно; стоп по убытку за сутки —
    реальные заявки выключаются сами до ручного включения;
  - «пульс» биржи (order heartbeat) раз в 5 с: если бот упал или завис, через ~10 с биржа сама снимает
    все заявки этого API-ключа (у бота 2 своих висящих заявок нет — он покупает сразу);
  - при старте и при появлении окна снимаем свои старые заявки в его токенах;
  - конец окна котирования, защита, пауза, выключение — заявки снимаются; не снялась (сеть) —
    повторяем, пока не снимется;
  - исполнение сверяем по самой заявке (size_matched) раз в ~0.5 с — в фоне, снятию это не мешает;
    после снятия — обязательно (тоже в фоне: новая заявка при перестановке не ждёт сверки старой);
  - рывок или конец условий, пока заявка ещё ставится, — снимаем сразу, как только биржа вернёт её номер;
  - изменился стакан окна — условия проверяем сразу (не ждём шага цикла), кончились — снимаем;
  - решаем по стакану БЕЗ своих заявок (v6.5): своя покупка, зеркальная продажа другой стороны, постановка
    в полёте, только что снятая — иначе реал реагирует сам на себя;
  - задержки биржи (постановка, снятие) меряем и показываем; тень реала S в тесте живёт с ними же;
  - выигрыш забирается вручную на сайте (Claim); автопогашение — LIVE_REDEEM=true (нужен Relayer API key).
Исполнения пишутся в базу как вариант «R» и видны в 📊 рядом с тестом того же варианта —
так сравниваем реальность с моделью.
"""
from __future__ import annotations
import asyncio
import logging
import math
import statistics
import time
from collections import deque
from dataclasses import dataclass

from config import settings
from src import book_stream, maker, market_discovery, pm_client, runtime_state as rt, speed, stats, storage

log = logging.getLogger("live")

EPS = 1e-9
MIN_ORDER = 5.0
LIVE_VARIANT_KEY = "R"
LIVE_VARIANTS = ("J", "L", "I", "K", "G", "A", "H", "F", "C", "E")
DONE_STATUSES = {"MATCHED", "CANCELED", "CANCELLED", "CANCELED_MARKET_RESOLVED", "CANCELED_NOT_ENOUGH_BALANCE",
                 "CANCELED_MARKET_NOT_FOUND", "CANCELED_EXPIRED_ORDER", "CANCELED_ORDER_TIMED_OUT", "INVALID",
                 "UNMATCHED"}


@dataclass
class LOrder:
    key: tuple                  # (ключ окна, сторона)
    slug: str
    token: str
    side: str
    price: float
    size: float
    oid: str
    placed: float
    matched: float = 0.0
    checked: float = 0.0


_orders: dict[tuple, LOrder] = {}
_pos: dict[tuple, list] = {}            # (ключ окна, сторона) -> [акций, $]
_last_fill: dict[tuple, float] = {}
_busy: set = set()
_backoff: dict[tuple, float] = {}
_loaded: set = set()
_cleaned: set = set()
_notified: set = set()
_tasks: set = set()
_polling: set = set()                   # сверка исполнения в полёте (снятию не мешает)
_placing: set = set()                   # постановка в полёте
_cancel_asap: dict = {}                 # ключ -> причина: снять, как только постановка вернёт номер
_nf: dict = {}                          # номер заявки -> сколько раз подряд биржа её «не знает»
_tok: dict = {}                         # токен -> ключ окна (для мгновенной реакции на стакан)
_inflight: dict = {}                    # ключ -> (цена, акций): постановка в полёте (в стакане она может быть раньше ответа)
_ghosts: list = []                      # [(до, ключ, цена, акций)]: только что снятые — стакан узнаёт о снятии не сразу
GHOST_SEC = 0.5
_unsettled: dict = {}                   # ключ -> (номер, когда сняли): исполнение снятой ещё не сверено —
UNSETTLED_MAX_SEC = 2.0                 # новую на этой стороне не ставим (иначе пропустим паузу после исполнения)
_lat = {k: deque(maxlen=200) for k in ("place", "cancel", "check")}
_life: deque = deque(maxlen=200)        # сколько заявка простояла в стакане до решения снять
_placed_ts: deque = deque(maxlen=1000)  # когда ставили (сколько постановок за 10 минут)
state = {"hb_id": "", "hb_last": 0.0, "hb_busy": False, "errors": 0, "last_error": "", "last_slow": 0.0,
         "balance": None, "balance_ts": 0.0}
_notify = None


def set_notifier(fn) -> None:
    global _notify
    _notify = fn


async def _say(text: str) -> None:
    if _notify is not None:
        try:
            await _notify(text)
        except Exception as exc:  # noqa: BLE001
            log.warning("Сообщение не ушло: %s", exc)


def _now() -> float:
    return time.time()


def reset() -> None:
    """Для тестов."""
    for d in (_orders, _pos, _last_fill, _backoff, _cancel_asap, _nf, _tok, _inflight, _unsettled):
        d.clear()
    _ghosts.clear()
    _day.update(ts=0.0, start=0.0, pnl=0.0)
    for s in (_busy, _loaded, _cleaned, _notified, _polling, _placing):
        s.clear()
    for q in (*_lat.values(), _life, _placed_ts):
        q.clear()
    state.update(hb_id="", hb_last=0.0, hb_busy=False, errors=0, last_error="", last_slow=0.0, balance=None,
                 balance_ts=0.0)


def is_on() -> bool:
    return bool(rt.get("live_on"))


def variant() -> str:
    v = rt.get("live_variant")
    return v if v in maker.VARIANTS and not maker.is_shadow(v) else "J"


def markets() -> set:
    return {tuple(m.split(":", 1)) for m in rt.get("live_markets")}


def _spawn(coro) -> None:
    t = asyncio.get_running_loop().create_task(coro)
    _tasks.add(t)
    t.add_done_callback(_tasks.discard)


def _err(where: str, exc) -> None:
    state["errors"] += 1
    state["last_error"] = f"{where}: {exc}"[:300]
    log.warning("💰 %s: %s", where, exc)
    storage.live_event(_now(), "error", note=f"{where}: {exc}")


def _not_found(exc) -> bool:
    return getattr(exc, "status", None) == 404 or "not found" in str(exc).lower()


def _would_cross(exc_or_text) -> bool:
    t = str(exc_or_text).lower()
    return "cross" in t and ("post-only" in t or "post only" in t or "post_only" in t)


def _lat_add(kind: str, sec: float) -> None:
    """Задержка биржи (от решения до ответа). Сами замеры — в тень реала S (берёт случайный), медианы — в
    базу (переживают перезапуск)."""
    if sec < 0 or sec > 30:
        return
    q = _lat[kind]
    q.append(sec)
    if kind in ("place", "cancel"):
        maker.shadow_samples[kind] = q              # тень берёт случайную из последних (с разбросом)
    if kind in ("place", "cancel") and len(q) >= 5:
        med = statistics.median(q)
        maker.shadow_lat[kind] = med
        if len(q) % 10 == 0:
            storage.set_setting("lat:" + kind, round(med, 3))


def lat_median(kind: str) -> float | None:
    q = _lat[kind]
    return statistics.median(q) if q else None


def load_latency() -> None:
    """Задержки, намеренные в прошлых запусках, — в тень реала S."""
    for kind in ("place", "cancel"):
        v = storage.get_setting("lat:" + kind)
        if v is not None:
            maker.shadow_lat[kind] = float(v)


# ----------------------------------------------------------------- позиции ----

def _load(w) -> None:
    """Реальные исполнения окна из базы (после перезапуска) — в позицию и паузу."""
    if w.key in _loaded:
        return
    _loaded.add(w.key)
    for t in w.tokens.values():
        _tok[t] = w.key
    for f in storage.fills_for_window(w.asset, w.tf, w.start):
        if f["variant"] != LIVE_VARIANT_KEY:
            continue
        k = (w.key, f["side"])
        p = _pos.setdefault(k, [0.0, 0.0])
        p[0] += f["shares"] or 0.0
        p[1] += f["usd"] or 0.0
        _last_fill[k] = max(_last_fill.get(k, 0.0), f["ts"] or 0.0)


def _win_cost(wkey) -> float:
    return sum(_pos.get((wkey, s), [0.0, 0.0])[1] for s in maker.SIDES)


def mine(w, now: float) -> dict:
    """Наши заявки окна так, как их видит стакан: в своём токене — покупки, в токене другой стороны — продажи
    по 1 − цена (стаканы Up и Down — зеркала). Плюс постановки в полёте и только что снятые: стакан узнаёт о
    постановке и снятии не в ту же миллисекунду, что и мы. {сторона: ({покупки}, {продажи})}."""
    bids = {s: {} for s in maker.SIDES}

    def add(side: str, price: float, size: float) -> None:
        if size > EPS:
            p = round(price, 6)
            bids[side][p] = bids[side].get(p, 0.0) + size
    for side in maker.SIDES:
        key = (w.key, side)
        o = _orders.get(key)
        if o is not None:
            add(side, o.price, o.size - o.matched)
        f = _inflight.get(key)
        if f is not None:
            add(side, f[0], f[1])
    for until, key, price, size in _ghosts:
        if until > now and key[0] == w.key:
            add(key[1], price, size)
    return {"Up": (bids["Up"], {round(1 - p, 6): q for p, q in bids["Down"].items()}),
            "Down": (bids["Down"], {round(1 - p, 6): q for p, q in bids["Up"].items()})}


def wanted(w, side: str, now: float, has_order: bool) -> tuple[float | None, float]:
    """(цена, акций) реальной заявки на этой стороне или (None, 0) — не ставить / снять."""
    if not is_on() or not rt.get("on") or (w.asset, w.tf) not in markets():     # ⏸ Пауза — тоже стоп
        return None, 0.0
    if not maker.in_zone(w, now) or maker.guarded(w.asset, now):
        return None, 0.0
    key = (w.key, side)
    if maker.is_fast(variant()) and w.fast_until.get((variant(), side), 0.0) > now:   # ⚡ рывок против стороны
        return None, 0.0
    if not has_order and now - _last_fill.get(key, 0.0) < rt.cooldown(w.tf):
        return None, 0.0
    price = maker.desired_price(w, side, now, variant(), mine=mine(w, now)[side])
    if price is None:
        return None, 0.0
    size = min(float(rt.get("live_size")), float(rt.get("live_max_shares")) - _pos.get(key, [0.0, 0.0])[0])
    room = float(rt.get("live_max_usd")) - _win_cost(w.key)
    size = min(size, math.floor(room / price + 1e-9))
    size = float(math.floor(size + 1e-9))
    if size < MIN_ORDER:
        return None, 0.0
    return price, size


# ------------------------------------------------------------------ заявки ----

async def _place(w, side: str, price: float, size: float, t_dec: float | None = None) -> None:
    key = (w.key, side)
    _busy.add(key)
    _placing.add(key)
    _inflight[key] = (price, size)
    t0 = t_dec if t_dec is not None else _now()
    try:
        c = await pm_client.get_client()
        resp = await c.place_limit_order(token_id=w.tokens[side], price=f"{price:.4f}".rstrip("0").rstrip("."),
                                         size=f"{size:g}", side="BUY", post_only=True)
        t1 = _now()
        oid = pm_client.field(resp, "order_id")
        ok = pm_client.field(resp, "ok")
        if oid and ok is not False:
            _lat_add("place", t1 - t0)
            _inflight.pop(key, None)
            _orders[key] = LOrder(key=key, slug=w.slug, token=w.tokens[side], side=side, price=price, size=size,
                                  oid=str(oid), placed=t1, checked=t1)
            _placed_ts.append(t1)
            storage.live_event(t0, "place", w.slug, side, str(oid), price, size, f"⏱{t1 - t0:.2f}")
            state["errors"] = 0
            reason = _cancel_asap.pop(key, None)
            if reason:                          # пока ставили — рывок или условия кончились: снимаем сразу
                _placing.discard(key)
                await _cancel(key, reason, t_dec=t1)
            return
        code = str(pm_client.field(resp, "code", "unknown"))
        msg = str(pm_client.field(resp, "message", ""))
        storage.live_event(t0, "reject", w.slug, side, "", price, size, f"{code}: {msg}")
        if code == "not_enough_balance":
            await disable("на кошельке не хватает денег на заявку")
        elif code == "post_only_would_cross" or _would_cross(msg):
            _backoff[key] = t1 + 1.0                  # цена ушла — поставим на следующем шаге
        else:
            _backoff[key] = t1 + 5.0
            _err("отказ биржи", f"{code}: {msg}")
    except Exception as exc:  # noqa: BLE001
        now = _now()
        if _would_cross(exc):                        # SDK бросает исключение вместо отказа — это не ошибка
            _backoff[key] = now + 1.0
            storage.live_event(t0, "reject", w.slug, side, "", price, size, "post-only: пересекла бы стакан")
        else:
            _backoff[key] = now + 5.0
            _err("заявка", exc)
    finally:
        _placing.discard(key)
        _inflight.pop(key, None)
        _cancel_asap.pop(key, None)
        _busy.discard(key)


async def _refresh(o: LOrder) -> str:
    """Свериться с биржей: сколько исполнено. Возвращает статус заявки (в верхнем регистре)."""
    c = await pm_client.get_client()
    od = await c.get_order(order_id=o.oid)
    m = float(pm_client.field(od, "size_matched", 0) or 0)
    if m > o.matched + 1e-9:
        _record_fill(o, m - o.matched)
        o.matched = m
    o.checked = _now()
    return str(pm_client.field(od, "status", "") or "").upper()


def _record_fill(o: LOrder, q: float) -> None:
    now = _now()
    wkey, side = o.key
    w = maker._wins.get(wkey)
    asset, tf, start = wkey
    ctx = maker._context(w, side, now) if w is not None else {}
    fid = storage.fill_insert(ts=now, variant=LIVE_VARIANT_KEY, asset=asset, tf=tf, start_ts=start, side=side,
                              price=o.price, shares=round(q, 4), usd=round(q * o.price, 6),
                              t_left=round(start + maker.DUR[tf] - now, 1), how="реальная", **ctx)
    p = _pos.setdefault(o.key, [0.0, 0.0])
    p[0] += q
    p[1] += q * o.price
    _last_fill[o.key] = now
    storage.live_event(now, "fill", o.slug, side, o.oid, o.price, q)
    if w is not None:
        for dt in maker.MARKOUTS:
            maker._markouts.append((now + dt, fid, wkey, side, o.price, dt))


async def _cancel(key: tuple, reason: str, t_dec: float | None = None) -> bool:
    """Снять заявку. Как только биржа подтвердила снятие — заявка убрана (можно ставить новую), а исполнение,
    случившееся до снятия, досверяем в фоне. False — снять не получилось (сеть), повторим."""
    o = _orders.get(key)
    if o is None:
        return True
    _busy.add(key)
    t0 = t_dec if t_dec is not None else _now()
    try:
        c = await pm_client.get_client()
        try:
            await c.cancel_order(order_id=o.oid)
        except Exception as exc:  # noqa: BLE001
            if not _not_found(exc):
                _backoff[key] = _now() + 1.0
                _err("снятие", exc)
                return False
        t1 = _now()
        _lat_add("cancel", t1 - t0)
        if t0 >= o.placed:
            _life.append(t0 - o.placed)
        _ghosts.append((t1 + GHOST_SEC, key, o.price, max(0.0, o.size - o.matched)))
        _unsettled[key] = (o.oid, t1)
        if _orders.get(key) is o:
            _orders.pop(key, None)
        storage.live_event(t0, "cancel", o.slug, o.side, o.oid, o.price, max(0.0, o.size - o.matched),
                           f"{reason} ⏱{t1 - t0:.2f}")
        _spawn(_final_check(o))
        return True
    finally:
        _busy.discard(key)


async def _final_check(o: LOrder, tries: int = 0) -> None:
    """После снятия: забрать исполнение, случившееся до него; если заявка всё ещё живая — снимать снова."""
    if tries:
        await asyncio.sleep(1.0)
    try:
        status = await _refresh(o)
    except Exception as exc:  # noqa: BLE001
        if _not_found(exc):
            _settled(o)
            return
        if tries < 5:
            _spawn(_final_check(o, tries + 1))
        else:
            _err("сверка после снятия", exc)
        return
    _settled(o)                             # исполнение снятой сверено (пауза после исполнения уже идёт)
    if status and status not in DONE_STATUSES and o.matched < o.size - 1e-9:
        if tries < 5:
            try:
                c = await pm_client.get_client()
                await c.cancel_order(order_id=o.oid)
            except Exception as exc:  # noqa: BLE001
                log.debug("Повторное снятие %s: %s", o.oid, exc)
            _spawn(_final_check(o, tries + 1))
        else:
            _err("снятие", f"заявка {o.oid} всё ещё {status}")


def _settled(o: LOrder) -> None:
    u = _unsettled.get(o.key)
    if u is not None and u[0] == o.oid:
        _unsettled.pop(o.key, None)


async def _replace(w, side: str, price: float, t_dec: float | None = None) -> None:
    key = (w.key, side)
    if await _cancel(key, "переставляю", t_dec=t_dec):
        p, size = wanted(w, side, _now(), has_order=True)       # переставляем — пауза после исполнения не мешает
        if p is not None and size >= MIN_ORDER:
            await _place(w, side, p, size)


async def _clean_tokens(w) -> None:
    """Снять свои старые заявки в токенах окна (остались от прошлого запуска)."""
    try:
        c = await pm_client.get_client()
        for t in w.tokens.values():
            await c.cancel_market_orders(asset_id=t)
    except Exception as exc:  # noqa: BLE001
        _err("уборка старых заявок", exc)


async def cancel_everything(reason: str) -> None:
    for key in list(_orders):
        if key not in _busy:
            await _cancel(key, reason)


async def disable(reason: str) -> None:
    if is_on():
        rt.set("live_on", False)
        storage.live_event(_now(), "off", note=reason)
        await cancel_everything(reason)
        await _say(f"💰 Реальные заявки ВЫКЛЮЧЕНЫ: {reason}. Включить снова — 💰 в /menu.")


async def _geo() -> dict | None:
    """Страна сервера глазами Polymarket (None — не получилось узнать)."""
    try:
        return await asyncio.wait_for(speed.geo(), timeout=6.0)
    except Exception as exc:  # noqa: BLE001
        log.warning("💰 страна сервера: %s", exc)
        return None


async def enable() -> str:
    """Проверки перед включением; включает и возвращает текст-итог (или причину отказа)."""
    if not settings.POLY_PRIVATE_KEY:
        return "⚠️ Нет POLY_PRIVATE_KEY — реальные заявки невозможны."
    g = await _geo()
    why = speed.restricted(g)
    if why:
        return (f"⛔ Сервер бота — в {str(g.get('country') or '?').upper()}: {why}. Реал отсюда не включаю — "
                f"перенеси бота на сервер в стране без ограничений Polymarket.")
    try:
        bal = await pm_client.get_usdc_balance()
    except Exception as exc:  # noqa: BLE001
        return f"⚠️ Не смог узнать баланс кошелька: {exc}"[:300]
    state["balance"], state["balance_ts"] = bal, _now()
    if bal is not None and bal < float(settings.LIVE_MIN_BALANCE):
        return f"⚠️ На кошельке ${bal:.2f} — меньше ${settings.LIVE_MIN_BALANCE:g}, не включаю."
    rt.set("live_on", True)
    _cleaned.clear()
    storage.live_event(_now(), "on", note=f"вариант {variant()}, рынки {','.join(rt.get('live_markets'))}")
    return ("✅ Реальные заявки включены" + (f" (на кошельке ${bal:.2f})" if bal is not None else "") + "."
            + ("" if g else " Страну сервера проверить не получилось — посмотри 📶."))


# ------------------------------------------------------------- пульс биржи ----

async def heartbeat(now: float) -> None:
    if not settings.LIVE_HEARTBEAT or now - state["hb_last"] < 5.0 or state["hb_busy"]:
        return
    state["hb_last"] = now
    state["hb_busy"] = True
    try:
        c = await pm_client.get_client()
        r = await c.send_order_heartbeat(heartbeat_id=state["hb_id"])
        state["hb_id"] = str(pm_client.field(r, "heartbeat_id", "") or state["hb_id"])
    except Exception as exc:  # noqa: BLE001
        hid = getattr(exc, "heartbeat_id", None)
        if hid is not None:                  # устаревший ID — биржа подсказала правильный, повторим сразу
            state["hb_id"] = str(hid)
            state["hb_last"] = 0.0
        else:
            _err("пульс", exc)
    finally:
        state["hb_busy"] = False


# ---------------------------------------------------------- итоги и погашение ----

_day = {"ts": 0.0, "start": 0.0, "pnl": 0.0}


def day_pnl(now: float, fresh: bool = False) -> float:
    """Итог реала за сутки. Считается одним запросом и не чаще раза в 5 с (цикл реала крутится 20 раз в секунду —
    раньше здесь каждый раз выгружались все исполнения дня, и бот тормозил)."""
    start = stats.day_start(now)
    if fresh or now - _day["ts"] >= 5.0 or _day["start"] != start:
        _day.update(ts=now, start=start, pnl=storage.variant_pnl_since(LIVE_VARIANT_KEY, start))
    return _day["pnl"]


async def check_day_loss(now: float) -> None:
    lim = float(rt.get("live_day_loss"))
    if lim > 0 and is_on():
        p = day_pnl(now)
        if p <= -lim:
            await disable(f"убыток за сутки {p:+.2f}$ (стоп −${lim:g})")


def _settled_live_windows(since: float) -> list[dict]:
    rows = storage.conn().execute(
        "SELECT w.asset, w.tf, w.start_ts, w.slug, w.outcome, w.settled_ts FROM mk_windows w "
        "WHERE w.settled_ts IS NOT NULL AND w.settled_ts>=? AND w.outcome IN ('Up','Down') AND EXISTS "
        "(SELECT 1 FROM mk_fills f WHERE f.variant=? AND f.asset=w.asset AND f.tf=w.tf AND f.start_ts=w.start_ts)",
        (int(since), LIVE_VARIANT_KEY)).fetchall()
    return [dict(r) for r in rows]


async def report_settled(now: float) -> None:
    """Итог каждого окна с реальными исполнениями — сообщением."""
    for r in _settled_live_windows(now - 1800):
        if r["slug"] in _notified:
            continue
        _notified.add(r["slug"])
        fl = [f for f in storage.fills_for_window(r["asset"], r["tf"], r["start_ts"]) if f["variant"] == LIVE_VARIANT_KEY]
        parts = []
        for s in maker.SIDES:
            sh = sum(f["shares"] for f in fl if f["side"] == s)
            usd = sum(f["usd"] for f in fl if f["side"] == s)
            if sh > 0:
                parts.append(f"{s} {sh:g} акц. по {usd / sh:.2f}")
        pnl = sum(f["pnl"] or 0.0 for f in fl)
        await _say(f"💰 {r['asset'].upper()} {r['tf']} {r['slug'].rsplit('-', 1)[-1]}: {', '.join(parts)} → "
                   f"исход {r['outcome']}, итог {pnl:+.2f}$. За сутки: {day_pnl(now, fresh=True):+.2f}$")


async def redeem_due(now: float) -> None:
    """Погасить выигрыш окон, где реально купили победившую сторону."""
    if not settings.LIVE_REDEEM:
        return
    rows = storage.conn().execute(
        "SELECT asset, tf, start_ts, SUM(shares) AS sh FROM mk_fills WHERE variant=? AND won=1 "
        "GROUP BY asset, tf, start_ts", (LIVE_VARIANT_KEY,)).fetchall()
    done = 0
    for r in rows:
        if done >= 3:
            break
        slug = maker.slug_of(r["asset"], r["tf"], r["start_ts"])
        rec = storage.redeem_get(slug)
        if rec and (rec["status"] == "ok" or (rec["tries"] or 0) >= 5):
            continue
        if now < r["start_ts"] + maker.DUR[r["tf"]] + 60:
            continue
        done += 1
        cid = None
        try:
            cid = await market_discovery.get_condition_id(slug)
            if not cid:
                raise RuntimeError("нет condition id")
            c = await pm_client.get_client()
            handle = await c.redeem_positions(condition_id=cid)
            waiter = getattr(handle, "wait", None)
            if waiter is not None:
                await asyncio.wait_for(waiter(), timeout=120)
            storage.redeem_set(slug, cid, "ok", f"{r['sh']:g} акций", now)
        except Exception as exc:  # noqa: BLE001
            storage.redeem_set(slug, cid, "error", str(exc), now)
            rec = storage.redeem_get(slug)
            if rec and rec["tries"] >= 5:
                await _say(f"⚠️ Не получилось погасить выигрыш {slug}: {exc}. Забери вручную на сайте (Claim).")


# -------------------------------------------------------------------- цикл ----

def on_threat(w, side: str, now: float, variants=None) -> None:
    """⚡ Рывок Binance против стороны: если сработал порог нашего варианта — реальную заявку этой стороны
    снимаем сразу, не дожидаясь шага цикла."""
    if not is_on() or not maker.is_fast(variant()) or (w.asset, w.tf) not in markets():
        return
    if variants is not None and variant() not in variants:
        return
    key = (w.key, side)
    if key in _placing:                 # ещё ставится — снимем, как только биржа вернёт номер
        _cancel_asap[key] = "⚡ рывок против стороны"
    elif key in _orders and key not in _busy:
        _busy.add(key)
        try:
            _spawn(_cancel(key, "⚡ рывок против стороны", t_dec=now))
        except RuntimeError:            # нет цикла (тесты без asyncio)
            _busy.discard(key)


def _react(w, side: str, now: float) -> None:
    """Условия для стороны кончились — снимаем сейчас (или сразу после постановки, если она в полёте)."""
    key = (w.key, side)
    if key in _placing:
        if wanted(w, side, now, has_order=True)[0] is None:
            _cancel_asap.setdefault(key, "условия закончились")
        return
    if key not in _orders or key in _busy:
        return
    if wanted(w, side, now, has_order=True)[0] is None:
        _busy.add(key)
        try:
            _spawn(_cancel(key, "условия закончились", t_dec=now))
        except RuntimeError:            # нет цикла (тесты без asyncio)
            _busy.discard(key)


def on_book(asset_id, recv_ms=None, server_ms=None) -> None:
    """Стакан нашего окна изменился — проверяем условия сразу, не дожидаясь шага цикла (стаканы Up и Down —
    зеркала, поэтому смотрим обе стороны)."""
    if not is_on():
        return
    wkey = _tok.get(asset_id)
    if wkey is None or not (_orders or _placing):
        return
    w = maker._wins.get(wkey)
    if w is None or (w.asset, w.tf) not in markets():
        return
    now = _now()
    for side in maker.SIDES:
        _react(w, side, now)


async def _poll(key: tuple, o: LOrder) -> None:
    """Сверка исполнения в фоне. «Не найдена» в первые секунды — биржа ещё не завела заявку, это не ошибка;
    не найдена 3 раза подряд и дольше 5 с — заявки на бирже нет, убираем."""
    _polling.add(key)
    t0 = _now()
    try:
        status = await _refresh(o)
        _lat_add("check", _now() - t0)
        _nf.pop(o.oid, None)
        if (o.matched >= o.size - 1e-9 or (status and status in DONE_STATUSES)) and _orders.get(key) is o:
            _orders.pop(key, None)
    except Exception as exc:  # noqa: BLE001
        o.checked = _now()
        if _not_found(exc):
            n = _nf[o.oid] = _nf.get(o.oid, 0) + 1
            if n >= 3 and _now() - o.placed > 5.0 and _orders.get(key) is o:
                _orders.pop(key, None)
                _nf.pop(o.oid, None)
                storage.live_event(_now(), "lost", o.slug, o.side, o.oid, o.price, max(0.0, o.size - o.matched),
                                   "биржа не знает такую заявку — убрал")
        else:
            _err("сверка исполнения", exc)
    finally:
        _polling.discard(key)


async def step(now: float) -> None:
    if not is_on():
        if _orders:
            await cancel_everything("реальные заявки выключены")
        return
    _spawn(heartbeat(now))
    if _ghosts:
        _ghosts[:] = [g for g in _ghosts if g[0] > now]
    requote = float(settings.LIVE_FAST_REQUOTE_SEC if maker.is_fast(variant()) else settings.LIVE_REQUOTE_SEC)
    for w in list(maker._wins.values()):
        if now < w.start or (w.asset, w.tf) not in markets():
            continue
        _load(w)
        if w.key not in _cleaned:
            _cleaned.add(w.key)
            _spawn(_clean_tokens(w))
        for side in maker.SIDES:
            key = (w.key, side)
            if key in _placing:                     # ставится: если условия уже кончились — снимем сразу после
                if wanted(w, side, now, has_order=True)[0] is None:
                    _cancel_asap.setdefault(key, "условия закончились")
                continue
            if key in _busy or _backoff.get(key, 0.0) > now:
                continue
            o = _orders.get(key)
            u = _unsettled.get(key)
            if o is None and u is not None and now - u[1] < UNSETTLED_MAX_SEC:
                continue                            # снятая могла исполниться — ждём сверки (как пауза в тесте)
            price, size = wanted(w, side, now, has_order=o is not None)
            if o is None:
                if price is not None:
                    _busy.add(key)
                    _inflight[key] = (price, size)      # другая сторона этого же шага уже учитывает её
                    _spawn(_place(w, side, price, size, t_dec=now))
            elif price is None:
                _busy.add(key)
                _spawn(_cancel(key, "условия закончились", t_dec=now))
            elif abs(o.price - price) > EPS and now - o.placed >= requote:
                _busy.add(key)
                _spawn(_replace(w, side, price, t_dec=now))
    for key in list(_orders):
        if key[0] not in maker._wins and key not in _busy:
            _busy.add(key)
            _spawn(_cancel(key, "окно закончилось", t_dec=now))
    for key, o in list(_orders.items()):
        if key in _busy or key in _polling or now - o.checked < float(settings.LIVE_POLL_SEC):
            continue
        o.checked = now
        _spawn(_poll(key, o))
    await check_day_loss(now)


async def slow(now: float) -> None:
    await report_settled(now)
    if is_on() or any(True for _ in storage.conn().execute(
            "SELECT 1 FROM mk_fills WHERE variant=? AND won=1 LIMIT 1", (LIVE_VARIANT_KEY,))):
        await redeem_due(now)


async def run_forever() -> None:
    if on_threat not in maker.threat_hooks:
        maker.threat_hooks.append(on_threat)
    book_stream.add_listener(on_book)
    load_latency()
    while True:
        now = _now()
        try:
            await step(now)
            if now - state["last_slow"] >= 20:
                state["last_slow"] = now
                await slow(now)
        except Exception as exc:  # noqa: BLE001
            log.exception("💰 ошибка цикла: %s", exc)
        await asyncio.sleep(float(settings.LIVE_LOOP_SEC))


# ------------------------------------------------------------------ тексты ----

def won_today(now: float) -> float:
    """Выигрыш реала за сутки (акций победившей стороны = $ к получению на сайте)."""
    return storage.variant_won_shares_since(LIVE_VARIANT_KEY, stats.day_start(now))


def latency_text(now: float | None = None) -> str:
    """Задержки биржи и как долго заявка стоит в стакане. Медиана в сотые доли секунды — признак, что реал
    дёргается (так было до v6.5, когда он видел в стакане сам себя: медиана 0.04 с)."""
    now = _now() if now is None else now
    pl, ca = lat_median("place"), lat_median("cancel")
    if pl is None and ca is None:
        return ""
    s = ("⏱ биржа: заявка " + (f"{pl:.2f} с" if pl is not None else "—") + ", снятие "
         + (f"{ca:.2f} с" if ca is not None else "—"))
    if _life:
        n10 = sum(1 for t in _placed_ts if now - t <= 600)
        s += f"\n🕒 заявка стоит в стакане: медиана {statistics.median(_life):.1f} с; постановок за 10 мин: {n10}"
    return s


def status_line(now: float | None = None) -> str:
    now = _now() if now is None else now
    if not is_on():
        return "💰 Реальные заявки: выключены"
    live = ", ".join(f"{o.side} {o.price:.2f}×{o.size - o.matched:g}" for o in _orders.values()) or "сейчас нет"
    mk = ", ".join(f"{a.upper()} {t}" for a, t in sorted(markets()))
    won = won_today(now)
    lt = latency_text(now)
    return (f"💰 Реальные заявки: ✅ вариант {variant()} на {mk}, {rt.get('live_size'):g} акц.; "
            f"в стакане: {live}; за сутки {day_pnl(now, fresh=True):+.2f}$"
            + (f"; к получению на сайте (Claim) за сутки ${won:.2f}" if won > 0 else "")
            + (f"\n{lt}" if lt else "")
            + (f"\n⚠️ последняя ошибка: {state['last_error']}" if state["errors"] else ""))
