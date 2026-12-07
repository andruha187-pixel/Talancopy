"""
💰 Реальные заявки мейкера. По умолчанию ВЫКЛЮЧЕНО — включается кнопкой 💰 в Telegram.

🧪 v7.1: пробные заявки (кнопка в 📶) — FAK-покупка по 0.01, которая не исполняется: делим время заявки на
«ждали, пока бот освободится», «подпись» и «сеть и биржа», на рывке и спокойно (speed.py → 📶 и speed.csv).
Выстрелы реала делим так же; задержка промахов теперь тоже идёт в бумагу. Окно, итог которого официально
оказался другим, — сообщение «Исправление итога» (maker.correction_hooks).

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

🔫 Снайпер (v7.0, live_variant T или V) — НЕ мейкер: в стакане не стоит. В тот же момент, что бумажный T (V),
и по той же цене: рывок Binance ≥ 0.15 ATR → заявка FAK «купить выигрывающую сторону не дороже лимита, что не
исполнилось — отменить» (place_market_order с max_price). Сумма — live_size акций по лимиту (не меньше $1),
лимиты окна и стоп за сутки — те же; комиссия тейкера — в цене (fee × p × (1 − p) на акцию, сверху суммы).
Каждый выстрел (попал / мимо, задержка, цены) — в live.csv (snipe), задержка — в бумажного T: как только
настоящих выстрелов ≥ 20, бумага берёт их (удержание биржи в них уже есть).
"""
from __future__ import annotations
import asyncio
import logging
import math
import statistics
import time
from collections import deque
from dataclasses import dataclass
from datetime import datetime

from config import settings
from src import book_stream, maker, market_discovery, pm_client, runtime_state as rt, speed, stats, storage

log = logging.getLogger("live")

EPS = 1e-9
MIN_ORDER = 5.0
LIVE_VARIANT_KEY = "R"
LIVE_VARIANTS = ("J", "T", "V", "L", "M", "N", "P", "I", "K", "G", "A", "H", "F", "C", "E")    # T, V — 🔫 снайпер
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
    t_dec: float = 0.0          # когда решили поставить
    cancel_dec: float = 0.0     # когда решили снять (0 — не снимали)
    cancel_why: str = ""
    stream_seen: float = 0.0    # сколько исполнения показал поток биржи
    ex_live: float = 0.0        # когда поток сообщил: заявка встала на бирже
    ex_cancel: float = 0.0      # когда поток сообщил: снята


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
_lat = {k: deque(maxlen=200) for k in ("place", "cancel", "cancel_move", "cancel_jump", "check", "taker")}
_lat_new = {k: 0 for k in _lat}             # новых замеров с последнего сохранения в базу
_life: deque = deque(maxlen=200)        # сколько заявка простояла в стакане до решения снять
_why: deque = deque(maxlen=3000)        # (когда, причина) снятий — что именно снимает заявку
_by_oid: dict = {}                      # номер -> заявка (живые и снятые за 15 мин) — для потока биржи
_seen_trades: dict = {}                 # номер сделки -> когда увидели (MINED/CONFIRMED той же сделки — пропуск)
_orphans: list = []                     # [(когда, номер заявки, акций)]: исполнение пришло раньше ответа на постановку
ORPHAN_SEC = 10.0
SNIPE_RECHECK_SEC = 2.0                 # 🔫 выстрел отложен биржей — сверяем через столько
SEND_TIMEOUT_SEC = 15.0                 # 🔫 / 🧪 подпись или отправка дольше — бросаем (сторона не «залипает»)
stream = {"state": "", "since": 0.0, "events": 0, "fills": 0, "first": 0, "late": 0, "err": ""}
shots = {"try": 0, "hit": 0, "miss": 0, "skip": 0, "err": 0}   # 🔫 выстрелы реала с запуска
_warmed: set = set()                    # 🔫 окна, для которых SDK уже знает рынок (первый выстрел не ждёт)
_stream_task = None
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
    for d in (_orders, _pos, _last_fill, _backoff, _cancel_asap, _nf, _tok, _inflight, _unsettled, _by_oid,
              _seen_trades):
        d.clear()
    _ghosts.clear()
    _orphans.clear()
    _why.clear()
    stream.update(state="", since=0.0, events=0, fills=0, first=0, late=0, err="")
    shots.update(**{k: 0 for k in shots})
    _warmed.clear()
    probe.update(last_jump=0.0, last_calm=0.0, busy=False, n=0, err=0, filled=0)
    _day.update(ts=0.0, start=0.0, pnl=0.0)
    for s in (_busy, _loaded, _cleaned, _notified, _polling, _placing):
        s.clear()
    for q in (*_lat.values(), _life, _placed_ts):
        q.clear()
    for k in _lat_new:
        _lat_new[k] = 0
    state.update(hb_id="", hb_last=0.0, hb_busy=False, errors=0, last_error="", last_slow=0.0, balance=None,
                 balance_ts=0.0)


def is_on() -> bool:
    return bool(rt.get("live_on"))


def variant() -> str:
    v = rt.get("live_variant")
    return v if v in maker.VARIANTS and not maker.is_shadow(v) else "J"


def is_sniper() -> bool:
    """🔫 Реал повторяет снайпера (T, V), а не мейкера."""
    return maker.is_taker(variant())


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


def cancel_kind(reason: str) -> str:
    """Какая это задержка снятия: на рывке (⚡ / 🛡 — на бирже толчея), перестановка или обычное."""
    r = reason or ""
    if r.startswith("⚡") or "⚡" in r or "🛡" in r:
        return "cancel_jump"
    if r.startswith("переставляю"):
        return "cancel_move"
    return "cancel"


def _lat_add(kind: str, sec: float) -> None:
    """Задержка биржи (от решения до ответа). Сами замеры — в тест (все варианты берут случайный из последних),
    медианы и последние 200 замеров — в базу (переживают перезапуск)."""
    if sec < 0 or sec > 30:
        return
    q = _lat[kind]
    q.append(sec)
    if kind in maker.LAT_KINDS:
        maker.shadow_samples[kind] = q              # тест берёт случайную из последних (с разбросом)
        _lat_new[kind] += 1
        if kind in ("place", "cancel") and len(q) >= 5:
            maker.shadow_lat[kind] = statistics.median(q)
        if _lat_new[kind] >= 20:
            _lat_new[kind] = 0
            storage.set_setting("lat_samples:" + kind, [round(x, 3) for x in q])
            if kind in ("place", "cancel"):
                storage.set_setting("lat:" + kind, round(statistics.median(q), 3))


def lat_median(kind: str) -> float | None:
    q = _lat[kind]
    return statistics.median(q) if q else None


def load_latency() -> None:
    """Задержки, намеренные в прошлых запусках, — в тест (без реала тест берёт их, а не замер 07.12)."""
    for kind in ("place", "cancel"):
        v = storage.get_setting("lat:" + kind)
        if v is not None:
            maker.shadow_lat[kind] = float(v)
    for kind in maker.LAT_KINDS:
        xs = storage.get_setting("lat_samples:" + kind)
        if isinstance(xs, list) and xs:
            q = _lat[kind]
            q.clear()
            q.extend(float(x) for x in xs[-q.maxlen:] if isinstance(x, (int, float)))
            if len(q) >= 20:
                maker.shadow_samples[kind] = q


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


def wanted_why(w, side: str, now: float, has_order: bool) -> tuple[float | None, float, str]:
    """(цена, акций, "") реальной заявки на этой стороне или (None, 0, почему) — не ставить / снять."""
    if not is_on() or not rt.get("on") or (w.asset, w.tf) not in markets():     # ⏸ Пауза — тоже стоп
        return None, 0.0, "реал выключен или пауза"
    if is_sniper():
        return None, 0.0, "реал — снайпер, в стакане не стоит"
    if not maker.in_zone(w, now):
        return None, 0.0, "окно котирования кончилось"
    if maker.guarded(w.asset, now):
        return None, 0.0, "🛡 защита"
    key = (w.key, side)
    if maker.is_fast(variant()) and w.fast_until.get((variant(), side), 0.0) > now:   # ⚡ рывок против стороны
        return None, 0.0, "⚡ пауза после рывка"
    if not has_order and now - _last_fill.get(key, 0.0) < rt.cooldown(w.tf):
        return None, 0.0, "пауза после исполнения"
    price, why = maker.quote(w, side, now, variant(), mine=mine(w, now)[side])
    if price is None:
        return None, 0.0, why
    size = min(float(rt.get("live_size")), float(rt.get("live_max_shares")) - _pos.get(key, [0.0, 0.0])[0])
    room = float(rt.get("live_max_usd")) - _win_cost(w.key)
    size = min(size, math.floor(room / price + 1e-9))
    size = float(math.floor(size + 1e-9))
    if size < MIN_ORDER:
        return None, 0.0, "лимит окна"
    return price, size, ""


def wanted(w, side: str, now: float, has_order: bool) -> tuple[float | None, float]:
    """(цена, акций) реальной заявки на этой стороне или (None, 0) — не ставить / снять."""
    price, size, _why_ = wanted_why(w, side, now, has_order)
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
            o = _orders[key] = LOrder(key=key, slug=w.slug, token=w.tokens[side], side=side, price=price, size=size,
                                      oid=str(oid), placed=t1, checked=t1, t_dec=t0)
            _by_oid[o.oid] = o
            _placed_ts.append(t1)
            _adopt_orphans(o)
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
        _record_fill(o, m - o.matched, src="сверка")
        o.matched = m
    o.checked = _now()
    return str(pm_client.field(od, "status", "") or "").upper()


def fill_note(o: LOrder, now: float, src: str) -> str:
    """Когда исполнилась относительно постановки и решения снять. «поток» — время точное (биржа сообщает через
    десятки мс), «сверка» — это время, когда бот узнал (до 0.5–1.5 с позже самого исполнения)."""
    parts = [src, f"через {now - o.placed:.2f} с после постановки"]
    if o.ex_live:
        parts.append(f"биржа поставила через {o.ex_live - o.t_dec:.2f} с после решения")
    if o.cancel_dec:
        d = now - o.cancel_dec
        if d >= 0:
            parts.append(f"снять решили за {d:.2f} с до этого ({o.cancel_why})")
        else:
            parts.append(f"снять решили через {-d:.2f} с после ({o.cancel_why})")
    return " · ".join(parts)


def _record_fill(o: LOrder, q: float, src: str = "сверка", at: float | None = None) -> None:
    now = _now() if at is None else at
    wkey, side = o.key
    w = maker._wins.get(wkey)
    asset, tf, start = wkey
    ctx = maker._context(w, side, now) if w is not None else {}
    fid = storage.fill_insert(ts=now, variant=LIVE_VARIANT_KEY, asset=asset, tf=tf, start_ts=start, side=side,
                              price=o.price, shares=round(q, 4), usd=round(q * o.price, 6),
                              t_left=round(start + maker.DUR[tf] - now, 1), how=src, **ctx)
    p = _pos.setdefault(o.key, [0.0, 0.0])
    p[0] += q
    p[1] += q * o.price
    _last_fill[o.key] = now
    storage.live_event(now, "fill", o.slug, side, o.oid, o.price, q, fill_note(o, now, src))
    if w is not None:
        for dt in maker.MARKOUTS:
            maker._markouts.append((now + dt, fid, wkey, side, o.price, dt))


async def _cancel(key: tuple, reason: str, t_dec: float | None = None) -> bool:
    """Снять заявку. Как только биржа подтвердила снятие — заявка убрана (можно ставить новую), а исполнение,
    случившееся до снятия, досверяем в фоне. False — снять не получилось (сеть), повторим."""
    o = _orders.get(key)
    if o is None:
        # заявки уже нет (исполнилась, пока снятие ждало очереди) — снимать нечего; ключ освобождаем, иначе
        # сторона так и осталась бы «занятой» до конца окна (вызывающий уже пометил её)
        if key not in _placing:
            _busy.discard(key)
        return True
    _busy.add(key)
    t0 = t_dec if t_dec is not None else _now()
    if not o.cancel_dec:
        o.cancel_dec, o.cancel_why = t0, reason
        _why.append((t0, why_kind(reason)))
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
        _lat_add(cancel_kind(reason), t1 - t0)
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
    if is_sniper() and variant() not in rt.get("variants"):     # бумажный двойник нужен: реал стреляет вместе с ним
        rt.set("variants", [x for x in maker.VARIANTS if x in list(rt.get("variants")) + [variant()]])
    rt.set("live_on", True)
    _cleaned.clear()
    _warmed.clear()
    storage.live_event(_now(), "on", note=f"вариант {variant()}, рынки {','.join(rt.get('live_markets'))}")
    return ("✅ Реальные заявки включены" + (f" — 🔫 снайпер {variant()}" if is_sniper() else "")
            + (f" (на кошельке ${bal:.2f})" if bal is not None else "") + "."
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


# ------------------------------------------------------------------ 🔫 снайпер ----

def _px(x: float) -> str:
    return f"{x:.4f}".rstrip("0").rstrip(".")


def _ask_now(token: str) -> str:
    a = book_stream.top_of_book(token)[2]
    return f"{a:.2f}" if a is not None else "—"


def on_snipe(w, v: str, side: str, token: str, limit: float, ask0: float, trig: float, now: float) -> None:
    """Бумажный снайпер выстрелил (maker.snipe_hooks) — если реал повторяет этот вариант на этом рынке, стреляем
    настоящей заявкой в тот же момент и по той же цене."""
    if not is_on() or not rt.get("on") or not is_sniper() or v != variant() or (w.asset, w.tf) not in markets():
        return
    key = (w.key, side)
    shots["try"] += 1
    _load(w)
    if key in _busy:                                    # прошлый выстрел по этой стороне ещё летит
        shots["skip"] += 1
        return
    amount = math.floor(max(float(rt.get("live_size")) * limit, 1.0) * 100 + 1e-6) / 100     # $, до центов
    est = amount / limit
    fee = est * maker.fee_rate(w.asset) * limit * (1 - limit)
    if (_pos.get(key, [0.0, 0.0])[0] + est > float(rt.get("live_max_shares")) + EPS
            or _win_cost(w.key) + amount + fee > float(rt.get("live_max_usd")) + EPS):
        shots["skip"] += 1                              # лимит окна
        return
    _busy.add(key)
    coro = _fire(w, side, token, limit, ask0, trig, amount, now)
    try:
        _spawn(coro)
    except RuntimeError as exc:                         # нет цикла событий
        coro.close()
        _busy.discard(key)
        shots["err"] += 1
        _err("выстрел", exc)


def _snipe_fill(w, side: str, oid: str, sh: float, usd: float, t0: float, t1: float, trig: float, ask0: float,
                limit: float, note: str = "") -> None:
    """Выстрел реала исполнился: sh акций за usd (без комиссии) — в базу как R «тейкер», комиссия — в цене."""
    key = (w.key, side)
    px = usd / sh
    fee = sh * maker.fee_rate(w.asset) * px * (1 - px)
    price = round((usd + fee) / sh, 6)
    shots["hit"] += 1
    ctx = maker._context(w, side, t1)
    fid = storage.fill_insert(ts=t1, variant=LIVE_VARIANT_KEY, asset=w.asset, tf=w.tf, start_ts=w.start, side=side,
                              price=price, shares=round(sh, 4), usd=round(usd + fee, 6), t_left=round(w.end - t1, 1),
                              how="тейкер", trig=trig, lat=round(t1 - t0, 3), ask0=ask0, **ctx)
    p = _pos.setdefault(key, [0.0, 0.0])
    p[0] += sh
    p[1] += usd + fee
    _last_fill[key] = t1
    storage.live_event(t0, "snipe", w.slug, side, oid, limit, round(sh, 4),
                       f"взял {sh:g} по {px:.3f} + комиссия ≈{fee / sh * 100:.2f}¢ (биржа: ${usd:.4f} за {sh:g}) · "
                       f"⏱{t1 - t0:.2f} · рывок {trig:.2f} ATR · было {ask0:.2f}" + (f" · {note}" if note else ""))
    for dt in maker.MARKOUTS:
        maker._markouts.append((t1 + dt, fid, w.key, side, price, dt))


async def _send_fak(c, token: str, amount: str, max_price: str, t0: float) -> tuple:
    """FAK-покупка с замером частей: (ответ или исключение, t1 — бот взялся, t2 — подписана, t3 — ответ биржи).
    SDK без create_market_order / post_order (старый, тесты) — одним вызовом, подпись тогда входит в «биржу»."""
    t1 = _now()
    t2 = None
    create, post = getattr(c, "create_market_order", None), getattr(c, "post_order", None)
    try:
        if create is not None and post is not None:
            signed = await asyncio.wait_for(create(token_id=token, side="BUY", amount=amount, max_price=max_price,
                                                   order_type="FAK"), SEND_TIMEOUT_SEC)
            t2 = _now()
            resp = await asyncio.wait_for(post(signed), SEND_TIMEOUT_SEC)
        else:
            t2 = t1
            resp = await asyncio.wait_for(c.place_market_order(token_id=token, side="BUY", amount=amount,
                                                               max_price=max_price, order_type="FAK"),
                                          SEND_TIMEOUT_SEC)
    except Exception as exc:  # noqa: BLE001
        t3 = _now()
        return exc, t1, (t3 if t2 is None else t2), t3
    return resp, t1, t2, _now()


async def _fire(w, side: str, token: str, limit: float, ask0: float, trig: float, amount: float, t0: float) -> None:
    """Настоящий выстрел: FAK — купить не дороже limit на amount $, что не исполнилось сразу — отменить."""
    key = (w.key, side)
    info = f"рывок {trig:.2f} ATR · было {ask0:.2f} · лимит {limit:.2f}"
    try:
        c = await pm_client.get_client()
        resp, t1, t2, t3 = await _send_fak(c, token, f"{amount:.2f}", _px(limit), t0)
        _lat_add("taker", t3 - t0)                       # v7.1: и у промахов (раньше терялись — исключение)
        speed.add_parts("shot", t1 - t0, t2 - t1, t3 - t2, True)        # выстрел — всегда на рывке
        tm = f"⏱{t3 - t0:.2f} (ждали бота {(t1 - t0) * 1000:.0f} мс, подпись {(t2 - t1) * 1000:.0f}, биржа {(t3 - t2) * 1000:.0f})"
        if isinstance(resp, Exception):
            if "no orders found to match" in str(resp).lower() or "fak" in str(resp).lower():
                shots["miss"] += 1
                storage.live_event(t0, "snipe", w.slug, side, "", limit, 0.0,
                                   f"мимо · {tm} · {info} · стало {_ask_now(token)}")
            else:
                shots["err"] += 1
                _err("выстрел", resp)
            return
        ok = pm_client.field(resp, "ok")
        status = str(pm_client.field(resp, "status", "") or "").lower()
        oid = str(pm_client.field(resp, "order_id", "") or "")
        if ok is not False and status == "matched":
            usd = float(pm_client.field(resp, "making_amount", 0) or 0)
            sh = float(pm_client.field(resp, "taking_amount", 0) or 0)
            if sh > EPS and usd > EPS:
                _snipe_fill(w, side, oid, sh, usd, t0, t3, trig, ask0, limit, note=tm)
                return
        if ok is not False and status in ("delayed", "live") and oid:
            storage.live_event(t0, "snipe", w.slug, side, oid, limit, 0.0,
                               f"биржа ответила «{status}» — сверю через 2 с · {tm} · {info}")
            _spawn(_snipe_check_later(w, side, oid, t0, trig, ask0, limit))
            return
        code = str(pm_client.field(resp, "code", "") or "")
        msg = str(pm_client.field(resp, "message", "") or "")
        if code == "not_enough_balance":
            shots["err"] += 1
            storage.live_event(t0, "reject", w.slug, side, oid, limit, 0.0, f"{code}: {msg}")
            await disable("на кошельке не хватает денег на выстрел")
            return
        if ok is not False or code in ("fak_not_filled", "fok_not_filled", "unmatched") or "no orders found" in msg.lower():
            shots["miss"] += 1
            storage.live_event(t0, "snipe", w.slug, side, oid, limit, 0.0,
                               f"мимо · {tm} · {info} · стало {_ask_now(token)}")
            return
        shots["err"] += 1
        storage.live_event(t0, "reject", w.slug, side, oid, limit, 0.0, f"{code}: {msg}")
        _err("отказ биржи на выстрел", f"{code}: {msg}")
    except Exception as exc:  # noqa: BLE001
        shots["err"] += 1
        _err("выстрел", exc)
    finally:
        _busy.discard(key)


async def _snipe_check_later(w, side: str, oid: str, t0: float, trig: float, ask0: float, limit: float) -> None:
    """Биржа не ответила сразу итогом (delayed / live) — через 2 с смотрим, сколько исполнилось (по лимиту)."""
    await asyncio.sleep(SNIPE_RECHECK_SEC)
    try:
        c = await pm_client.get_client()
        od = await c.get_order(order_id=oid)
        m = float(pm_client.field(od, "size_matched", 0) or 0)
        if m > EPS:
            _snipe_fill(w, side, oid, m, m * limit, t0, _now(), trig, ask0, limit, note="цена — по лимиту (сверка)")
        else:
            shots["miss"] += 1
            storage.live_event(_now(), "snipe", w.slug, side, oid, limit, 0.0, "мимо (после сверки)")
        status = str(pm_client.field(od, "status", "") or "").upper()
        if status and status not in DONE_STATUSES:
            try:
                await c.cancel_order(order_id=oid)          # FAK висеть не должна — на всякий случай снимаем
            except Exception as exc:  # noqa: BLE001
                log.debug("🔫 снятие %s: %s", oid, exc)
    except Exception as exc:  # noqa: BLE001
        _err("сверка выстрела", exc)


async def _prewarm(w) -> None:
    """SDK узнаёт рынок (шаг цены, комиссию) при первой заявке — делаем это заранее подписью без отправки,
    иначе первый выстрел в каждом окне ждал бы лишний запрос."""
    try:
        c = await pm_client.get_client()
        fn = getattr(c, "create_limit_order", None)
        if fn is None:
            return
        for t in w.tokens.values():
            await fn(token_id=t, price="0.5", size="5", side="BUY")
    except Exception as exc:  # noqa: BLE001
        log.debug("🔫 подготовка рынка %s: %s", w.slug, exc)


async def _sniper_step(now: float) -> None:
    """Реал — снайпер: заявок в стакане нет (остались от мейкера — снимаем), рынки готовим заранее."""
    if _orders:
        await cancel_everything("реал — снайпер")
    for w in list(maker._wins.values()):
        if (w.asset, w.tf) not in markets() or now > w.end:
            continue
        _load(w)
        if w.key not in _warmed:
            _warmed.add(w.key)
            _spawn(_prewarm(w))
    await check_day_loss(now)


# ------------------------------------------------------- 🧪 пробные заявки ----
# v7.1: где наша секунда? FAK-покупка по 0.01 — дешевле любой продажи (стреляем только в токен, где продажа ≥ 0.05),
# поэтому не исполняется, а биржа её не держит (удержание — только у тех, что сразу исполнятся). Делим время на
# «ждали, пока бот освободится» (решение → начало работы), «подготовка и подпись» и «сеть и биржа». На рывке и
# спокойно. Денег не тратит; включается в 📶.
PROBE_PRICE = "0.01"
probe = {"last_jump": 0.0, "last_calm": 0.0, "busy": False, "n": 0, "err": 0, "filled": 0}


def _probe_target(asset: str, now: float, prefer: str | None = None):
    """Окно рынка реала (сейчас идущее) и токен, где пробная покупка по 0.01 точно не исполнится."""
    for w in maker._wins.values():
        if w.asset != asset or (w.asset, w.tf) not in markets() or now < w.start or w.end - now < 30:
            continue
        for side in ([prefer] if prefer else []) + [s for s in maker.SIDES if s != prefer]:
            ask = book_stream.top_of_book(w.tokens[side])[2]
            if ask is not None and ask >= 0.05:
                return w, side, w.tokens[side]
    return None


def on_jump(asset: str, chg: float, now: float) -> None:
    """Начало рывка Binance (maker.jump_hooks): пробная заявка в сторону, куда стрелял бы снайпер."""
    if not rt.get("probe_on") or probe["busy"] or now - probe["last_jump"] < float(settings.PROBE_JUMP_COOL_SEC):
        return
    tgt = _probe_target(asset, now, "Up" if chg > 0 else "Down")
    if tgt is None:
        return
    probe["last_jump"] = now
    probe["busy"] = True
    coro = _probe_run(*tgt, "j", now)
    try:
        _spawn(coro)
    except RuntimeError:
        coro.close()
        probe["busy"] = False


async def _probe_run(w, side: str, token: str, mode: str, t0: float) -> None:
    try:
        c = await pm_client.get_client()
        resp, t1, t2, t3 = await _send_fak(c, token, "1", PROBE_PRICE, t0)
        speed.add_parts("probe", t1 - t0, t2 - t1, t3 - t2, mode == "j")
        probe["n"] += 1
        got = 0.0
        if isinstance(resp, Exception):
            res = str(resp)[:70]
        else:
            res = str(pm_client.field(resp, "status", "") or pm_client.field(resp, "code", "") or "?")
            if str(pm_client.field(resp, "status", "") or "").lower() == "matched":
                got = float(pm_client.field(resp, "taking_amount", 0) or 0)
        if got > EPS:                                     # не должно быть: продажа была ≥ 0.05
            probe["filled"] += 1
            _err("пробная заявка исполнилась", f"{got:g} акций по ≤ 0.01")
        storage.live_event(t0, "probe", w.slug, side, "", float(PROBE_PRICE), got,
                           f"{'рывок' if mode == 'j' else 'спокойно'} · ждали бота {(t1 - t0) * 1000:.0f} мс · "
                           f"подпись {(t2 - t1) * 1000:.0f} мс · сеть и биржа {(t3 - t2) * 1000:.0f} мс · "
                           f"ответ: {res}")
    except Exception as exc:  # noqa: BLE001
        probe["err"] += 1
        log.warning("🧪 пробная заявка: %s", exc)
    finally:
        probe["busy"] = False


async def probe_calm(now: float) -> None:
    """Спокойная пробная заявка раз в PROBE_CALM_SEC (не во время рывка) — для сравнения."""
    if (not rt.get("probe_on") or probe["busy"] or speed.in_jump(now)
            or now - probe["last_calm"] < float(settings.PROBE_CALM_SEC)):
        return
    for asset in {a for a, _t in markets()}:
        tgt = _probe_target(asset, now)
        if tgt is None:
            continue
        w = tgt[0]
        if w.key not in _warmed:                        # рынок SDK уже знает — подпись без лишнего запроса
            _warmed.add(w.key)
            _spawn(_prewarm(w))
            return
        probe["last_calm"] = now
        probe["busy"] = True
        _spawn(_probe_run(*tgt, "c", now))             # в фоне — цикл реала не ждёт
        return


def probe_text() -> str:
    if not rt.get("probe_on"):
        return "🧪 Пробные заявки (замер задержек): выключены"
    return (f"🧪 Пробные заявки: включены — сделано {probe['n']}"
            + (f", ошибок {probe['err']}" if probe["err"] else "")
            + (f", ⚠️ исполнилось {probe['filled']}" if probe["filled"] else ""))


# ------------------------------------------------- исправление итога окна ----

def on_correction(row: dict, official: str, old: dict, new: dict) -> None:
    """Официальный исход не совпал с быстрым итогом бота — если в окне были реальные покупки, сообщить."""
    if LIVE_VARIANT_KEY not in new:
        return
    when = datetime.fromtimestamp(int(row["start_ts"]), stats.tz()).strftime("%H:%M")
    end = datetime.fromtimestamp(int(row["start_ts"]) + maker.DUR.get(row["tf"], 300), stats.tz()).strftime("%H:%M")
    msg = (f"⚠️ Исправление итога: {str(row['asset']).upper()} {row['tf']} {when}–{end} — официально {official} "
           f"(бот сначала посчитал {row.get('outcome')}). Реал по окну: {old.get(LIVE_VARIANT_KEY, 0.0):+.2f}$ → "
           f"{new[LIVE_VARIANT_KEY]:+.2f}$. За сутки: {day_pnl(_now(), fresh=True):+.2f}$")
    coro = _say(msg)
    try:
        _spawn(coro)
    except RuntimeError:
        coro.close()


def shots_text() -> str:
    if not shots["try"]:
        return ""
    n = shots["hit"] + shots["miss"]
    return (f"🔫 выстрелов реала с запуска: {shots['try']}, попал {shots['hit']}"
            + (f" из {n} ({shots['hit'] * 100 / n:.0f}%)" if n else "")
            + (f", не стрелял (лимит окна / ещё летит) {shots['skip']}" if shots["skip"] else "")
            + (f", ошибок {shots['err']}" if shots["err"] else ""))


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
        price, _s, why = wanted_why(w, side, now, has_order=True)
        if price is None:
            _cancel_asap.setdefault(key, f"условия закончились: {why}")
        return
    if key not in _orders or key in _busy:
        return
    price, _s, why = wanted_why(w, side, now, has_order=True)
    if price is None:
        _busy.add(key)
        try:
            _spawn(_cancel(key, f"условия закончились: {why}", t_dec=now))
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
    if is_sniper():
        await _sniper_step(now)
        return
    if _ghosts:
        _ghosts[:] = [g for g in _ghosts if g[0] > now]
    if len(_by_oid) > 500 or len(_seen_trades) > 2000:
        _prune(now)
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
                price, _s, why = wanted_why(w, side, now, has_order=True)
                if price is None:
                    _cancel_asap.setdefault(key, f"условия закончились: {why}")
                continue
            if key in _busy or _backoff.get(key, 0.0) > now:
                continue
            o = _orders.get(key)
            u = _unsettled.get(key)
            if o is None and u is not None and now - u[1] < UNSETTLED_MAX_SEC:
                continue                            # снятая могла исполниться — ждём сверки (как пауза в тесте)
            price, size, why = wanted_why(w, side, now, has_order=o is not None)
            if o is None:
                if price is not None:
                    _busy.add(key)
                    _inflight[key] = (price, size)      # другая сторона этого же шага уже учитывает её
                    _spawn(_place(w, side, price, size, t_dec=now))
            elif price is None:
                _busy.add(key)
                _spawn(_cancel(key, f"условия закончились: {why}", t_dec=now))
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


# ----------------------------------------------------- поток своих заявок и сделок ----

def why_kind(reason: str) -> str:
    """Причина снятия без чисел — для подсчёта: «условия закончились: покупателей мало: 35% < 40%» →
    «покупателей мало»."""
    r = reason or "?"
    if r.startswith("условия закончились"):
        r = r.split(":", 1)[1].strip() if ":" in r else "условия закончились"
    if r.startswith("⚡ рывок"):
        return "⚡ рывок Binance"
    return r.split(":", 1)[0].strip()


def _prune(now: float) -> None:
    for oid, o in list(_by_oid.items()):
        if now - o.placed > 900 and (o.key not in _orders or _orders[o.key] is not o):
            _by_oid.pop(oid, None)
    for tid, t in list(_seen_trades.items()):
        if now - t > 900:
            _seen_trades.pop(tid, None)


def _shares(x, o: LOrder) -> float:
    """Акции из события биржи (на случай, если пришли в микро-единицах 1e6)."""
    q = float(x)
    if q > o.size * 100:
        q /= 1_000_000
    return q


def _stream_fill(o: LOrder, q: float, at: float | None = None) -> None:
    """Поток биржи сообщил об исполнении: записываем сразу (время точное). Сверка потом добавит только то,
    чего поток не показал, — дважды одно исполнение не запишется."""
    stream["fills"] += 1
    o.stream_seen = min(o.size, o.stream_seen + q)
    extra = o.stream_seen - o.matched
    if extra <= 1e-6:
        stream["late"] += 1                 # сверка узнала раньше потока
        return
    stream["first"] += 1
    _record_fill(o, extra, src="поток", at=at)
    o.matched = o.stream_seen
    if o.matched >= o.size - 1e-9 and _orders.get(o.key) is o:
        _orders.pop(o.key, None)            # исполнилась целиком — на бирже её уже нет


def on_user_event(ev, now: float | None = None) -> None:
    """Событие потока биржи о наших заявках и сделках (user channel)."""
    now = _now() if now is None else now
    stream["events"] += 1
    typ = str(pm_client.field(ev, "type") or "").lower()
    p = pm_client.field(ev, "payload")
    if p is None:
        return
    if typ == "trade":
        tid = str(pm_client.field(p, "id") or "")
        if not tid or tid in _seen_trades:
            return                          # MINED / CONFIRMED той же сделки
        _seen_trades[tid] = now
        for mo in pm_client.field(p, "maker_orders") or ():
            oid = str(pm_client.field(mo, "order_id") or "")
            amount = pm_client.field(mo, "matched_amount") or 0
            o = _by_oid.get(oid)
            if o is None:
                # может быть наша заявка, на постановку которой биржа ещё не ответила, — подождём её номер
                if oid:
                    _orphans.append((now, oid, amount))
                    if len(_orphans) > 200:
                        del _orphans[:100]
                continue
            try:
                q = _shares(amount, o)
            except (TypeError, ValueError):
                continue
            if q > 0:
                _stream_fill(o, q)
    elif typ == "order":
        o = _by_oid.get(str(pm_client.field(p, "id") or ""))
        if o is None:
            return
        et = str(pm_client.field(p, "order_event_type") or "").upper()
        if et == "PLACEMENT" and not o.ex_live:
            o.ex_live = now
        elif et == "CANCELLATION" and not o.ex_cancel:
            o.ex_cancel = now


def _adopt_orphans(o: LOrder) -> None:
    """Номер заявки пришёл — забрать исполнения, которые поток показал раньше (с их настоящим временем)."""
    if not _orphans:
        return
    now = _now()
    keep = []
    for t, oid, amount in _orphans:
        if oid == o.oid:
            try:
                q = _shares(amount, o)
            except (TypeError, ValueError):
                continue
            if q > 0:
                _stream_fill(o, q, at=t)
        elif now - t < ORPHAN_SEC:
            keep.append((t, oid, amount))
    _orphans[:] = keep


def _user_spec():
    from polymarket.streams import UserSpec
    return UserSpec()


async def _user_stream() -> None:
    c = await pm_client.get_client()
    handle = await c.subscribe(_user_spec())
    stream.update(state="✅", since=_now(), err="")
    try:
        async for ev in handle:
            try:
                on_user_event(ev)
            except Exception as exc:  # noqa: BLE001 — одно кривое событие не должно рвать поток
                log.warning("💰 событие потока: %s", exc)
            if not is_on():
                break
    finally:
        try:
            await handle.close()
        except Exception:  # noqa: BLE001
            pass


async def user_stream_forever() -> None:
    """Поток своих заявок и сделок биржи: об исполнении узнаём через десятки мс (сверка раз в 0.5 с — запасная)."""
    while True:
        if not is_on():
            stream["state"] = ""
            await asyncio.sleep(2.0)
            continue
        try:
            await _user_stream()
            if is_on():
                stream.update(state="⚠️", err="поток закрылся — переподключаюсь")
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            stream.update(state="⚠️", err=f"{type(exc).__name__}: {exc}"[:200])
            log.warning("💰 поток исполнений: %s", exc)
        await asyncio.sleep(15.0 if stream["state"] == "⚠️" else 1.0)


def why_text(now: float, minutes: int = 10, top: int = 4) -> str:
    """Что снимало заявки за последние minutes минут."""
    c: dict = {}
    for t, k in _why:
        if now - t <= minutes * 60:
            c[k] = c.get(k, 0) + 1
    if not c:
        return ""
    items = sorted(c.items(), key=lambda kv: -kv[1])[:top]
    return f"🧾 снимали за {minutes} мин: " + ", ".join(f"{k} — {n}" for k, n in items)


def stream_text() -> str:
    if not stream["state"]:
        return ""
    if stream["state"] == "✅":
        return (f"📡 поток исполнений биржи: ✅ (исполнений {stream['fills']}, раньше сверки {stream['first']}, "
                f"позже {stream['late']})")
    return f"📡 поток исполнений биржи: ⚠️ {stream['err']} — исполнения узнаю сверкой раз в 0.5 с"


async def run_forever() -> None:
    if on_threat not in maker.threat_hooks:
        maker.threat_hooks.append(on_threat)
    if on_snipe not in maker.snipe_hooks:
        maker.snipe_hooks.append(on_snipe)
    if on_jump not in maker.jump_hooks:
        maker.jump_hooks.append(on_jump)
    if on_correction not in maker.correction_hooks:
        maker.correction_hooks.append(on_correction)
    book_stream.add_listener(on_book)
    load_latency()
    global _stream_task
    if _stream_task is None or _stream_task.done():
        _stream_task = asyncio.get_running_loop().create_task(user_stream_forever())
    while True:
        now = _now()
        try:
            await probe_calm(now)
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
    if pl is None and ca is None and lat_median("taker") is None:
        return ""
    cj = lat_median("cancel_jump")
    tk = lat_median("taker")
    s = ("⏱ биржа: заявка " + (f"{pl:.2f} с" if pl is not None else "—") + ", снятие "
         + (f"{ca:.2f} с" if ca is not None else "—") + (f", на рывке {cj:.2f} с" if cj is not None else "")
         + (f", 🔫 выстрел {tk:.2f} с (с удержанием биржи; замеров {len(_lat['taker'])})" if tk is not None else ""))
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
    if is_sniper():
        extra = [x for x in (shots_text(),) if x]
        return (f"💰 Реальные заявки: ✅ 🔫 снайпер {variant()} на {mk}, {rt.get('live_size'):g} акц. в выстреле; "
                f"за сутки {day_pnl(now, fresh=True):+.2f}$"
                + (f"; к получению на сайте (Claim) за сутки ${won:.2f}" if won > 0 else "")
                + (f"\n{lt}" if lt else "")
                + "".join(f"\n{x}" for x in extra)
                + (f"\n⚠️ последняя ошибка: {state['last_error']}" if state["errors"] else ""))
    extra = [x for x in (stream_text(), why_text(now)) if x]
    return (f"💰 Реальные заявки: ✅ вариант {variant()} на {mk}, {rt.get('live_size'):g} акц.; "
            f"в стакане: {live}; за сутки {day_pnl(now, fresh=True):+.2f}$"
            + (f"; к получению на сайте (Claim) за сутки ${won:.2f}" if won > 0 else "")
            + (f"\n{lt}" if lt else "")
            + "".join(f"\n{x}" for x in extra)
            + (f"\n⚠️ последняя ошибка: {state['last_error']}" if state["errors"] else ""))
