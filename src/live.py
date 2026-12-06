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
  - исполнение сверяем по самой заявке (size_matched) раз в ~1 с и обязательно после снятия;
  - выигрыш после итога окна погашается (redeem) автоматически.
Исполнения пишутся в базу как вариант «R» и видны в 📊 рядом с тестом того же варианта —
так сравниваем реальность с моделью.
"""
from __future__ import annotations
import asyncio
import logging
import math
import time
from dataclasses import dataclass

from config import settings
from src import book_stream, maker, market_discovery, pm_client, runtime_state as rt, stats, storage

log = logging.getLogger("live")

EPS = 1e-9
MIN_ORDER = 5.0
LIVE_VARIANT_KEY = "R"
LIVE_VARIANTS = ("I", "J", "K", "G", "A", "H", "F", "C", "E")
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
state = {"hb_id": "", "hb_last": 0.0, "errors": 0, "last_error": "", "last_slow": 0.0, "balance": None,
         "balance_ts": 0.0}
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
    for d in (_orders, _pos, _last_fill, _backoff):
        d.clear()
    for s in (_busy, _loaded, _cleaned, _notified):
        s.clear()
    state.update(hb_id="", hb_last=0.0, errors=0, last_error="", last_slow=0.0, balance=None, balance_ts=0.0)


def is_on() -> bool:
    return bool(rt.get("live_on"))


def variant() -> str:
    v = rt.get("live_variant")
    return v if v in maker.VARIANTS else "I"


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


# ----------------------------------------------------------------- позиции ----

def _load(w) -> None:
    """Реальные исполнения окна из базы (после перезапуска) — в позицию и паузу."""
    if w.key in _loaded:
        return
    _loaded.add(w.key)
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


def _own_bid(w, side: str) -> float:
    """Сколько акций нашей реальной заявки стоит на лучшей цене покупки (для доли покупателей)."""
    o = _orders.get((w.key, side))
    if o is None:
        return 0.0
    bid = book_stream.top_of_book(w.tokens[side])[0]
    if bid is None or abs(o.price - bid) > EPS:
        return 0.0
    return max(0.0, o.size - o.matched)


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
    price = maker.desired_price(w, side, now, variant(), own_bid=_own_bid(w, side))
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

async def _place(w, side: str, price: float, size: float) -> None:
    key = (w.key, side)
    _busy.add(key)
    now = _now()
    try:
        c = await pm_client.get_client()
        resp = await c.place_limit_order(token_id=w.tokens[side], price=f"{price:.4f}".rstrip("0").rstrip("."),
                                         size=f"{size:g}", side="BUY", post_only=True)
        oid = pm_client.field(resp, "order_id")
        ok = pm_client.field(resp, "ok")
        if oid and ok is not False:
            _orders[key] = LOrder(key=key, slug=w.slug, token=w.tokens[side], side=side, price=price, size=size,
                                  oid=str(oid), placed=now)
            storage.live_event(now, "place", w.slug, side, str(oid), price, size)
            state["errors"] = 0
            return
        code = str(pm_client.field(resp, "code", "unknown"))
        msg = str(pm_client.field(resp, "message", ""))
        storage.live_event(now, "reject", w.slug, side, "", price, size, f"{code}: {msg}")
        if code == "not_enough_balance":
            await disable("на кошельке не хватает денег на заявку")
        elif code == "post_only_would_cross":
            _backoff[key] = now + 1.0                 # цена ушла — поставим на следующем шаге
        else:
            _backoff[key] = now + 5.0
            _err("отказ биржи", f"{code}: {msg}")
    except Exception as exc:  # noqa: BLE001
        _backoff[key] = now + 5.0
        _err("заявка", exc)
    finally:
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


async def _cancel(key: tuple, reason: str) -> bool:
    """Снять заявку и забрать исполнение, случившееся до снятия. False — не снялась (повторим)."""
    o = _orders.get(key)
    if o is None:
        return True
    _busy.add(key)
    now = _now()
    try:
        c = await pm_client.get_client()
        try:
            await c.cancel_order(order_id=o.oid)
        except Exception as exc:  # noqa: BLE001 — уже исполнена/снята или сеть: решит сверка ниже
            log.debug("Снятие %s: %s", o.oid, exc)
        try:
            status = await _refresh(o)
        except Exception as exc:  # noqa: BLE001
            if getattr(exc, "status", None) == 404:     # биржа такой заявки не знает — снимать нечего
                status = "CANCELED"
            else:
                raise
        if status and status not in DONE_STATUSES and o.matched < o.size - 1e-9:
            _backoff[key] = now + 2.0
            _err("снятие", f"заявка {o.oid} всё ещё {status}")
            return False
        _orders.pop(key, None)
        storage.live_event(now, "cancel", o.slug, o.side, o.oid, o.price, max(0.0, o.size - o.matched), reason)
        return True
    except Exception as exc:  # noqa: BLE001
        _backoff[key] = now + 2.0
        _err("снятие", exc)
        return False
    finally:
        _busy.discard(key)


async def _replace(w, side: str, price: float) -> None:
    key = (w.key, side)
    if await _cancel(key, "переставляю"):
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


async def enable() -> str:
    """Проверки перед включением; включает и возвращает текст-итог (или причину отказа)."""
    if not settings.POLY_PRIVATE_KEY:
        return "⚠️ Нет POLY_PRIVATE_KEY — реальные заявки невозможны."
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
    return "✅ Реальные заявки включены" + (f" (на кошельке ${bal:.2f})" if bal is not None else "") + "."


# ------------------------------------------------------------- пульс биржи ----

async def heartbeat(now: float) -> None:
    if not settings.LIVE_HEARTBEAT or now - state["hb_last"] < 5.0:
        return
    state["hb_last"] = now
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


# ---------------------------------------------------------- итоги и погашение ----

def day_pnl(now: float) -> float:
    return sum(f["pnl"] for f in storage.fills_between(stats.day_start(now), now + 1)
               if f["variant"] == LIVE_VARIANT_KEY and f["pnl"] is not None)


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
                   f"исход {r['outcome']}, итог {pnl:+.2f}$. За сутки: {day_pnl(now):+.2f}$")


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
    if key in _orders and key not in _busy:
        _busy.add(key)
        try:
            _spawn(_cancel(key, "⚡ рывок против стороны"))
        except RuntimeError:            # нет цикла (тесты без asyncio)
            _busy.discard(key)


async def step(now: float) -> None:
    if not is_on():
        if _orders:
            await cancel_everything("реальные заявки выключены")
        return
    await heartbeat(now)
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
            if key in _busy or _backoff.get(key, 0.0) > now:
                continue
            o = _orders.get(key)
            price, size = wanted(w, side, now, has_order=o is not None)
            if o is None:
                if price is not None:
                    _busy.add(key)
                    _spawn(_place(w, side, price, size))
            elif price is None:
                _busy.add(key)
                _spawn(_cancel(key, "условия закончились"))
            elif abs(o.price - price) > EPS and now - o.placed >= requote:
                _busy.add(key)
                _spawn(_replace(w, side, price))
    for key in list(_orders):
        if key[0] not in maker._wins and key not in _busy:
            _busy.add(key)
            _spawn(_cancel(key, "окно закончилось"))
    for key, o in list(_orders.items()):
        if key in _busy or now - o.checked < float(settings.LIVE_POLL_SEC):
            continue
        _busy.add(key)
        try:
            status = await _refresh(o)
            if o.matched >= o.size - 1e-9 or (status and status in DONE_STATUSES):
                _orders.pop(key, None)
        except Exception as exc:  # noqa: BLE001
            _err("сверка исполнения", exc)
            o.checked = now
        finally:
            _busy.discard(key)
    await check_day_loss(now)


async def slow(now: float) -> None:
    await report_settled(now)
    if is_on() or any(True for _ in storage.conn().execute(
            "SELECT 1 FROM mk_fills WHERE variant=? AND won=1 LIMIT 1", (LIVE_VARIANT_KEY,))):
        await redeem_due(now)


async def run_forever() -> None:
    if on_threat not in maker.threat_hooks:
        maker.threat_hooks.append(on_threat)
    while True:
        now = _now()
        try:
            await step(now)
            if now - state["last_slow"] >= 20:
                state["last_slow"] = now
                await slow(now)
        except Exception as exc:  # noqa: BLE001
            log.exception("💰 ошибка цикла: %s", exc)
        await asyncio.sleep(0.2)


# ------------------------------------------------------------------ тексты ----

def status_line(now: float | None = None) -> str:
    now = _now() if now is None else now
    if not is_on():
        return "💰 Реальные заявки: выключены"
    live = ", ".join(f"{o.side} {o.price:.2f}×{o.size - o.matched:g}" for o in _orders.values()) or "сейчас нет"
    mk = ", ".join(f"{a.upper()} {t}" for a, t in sorted(markets()))
    return (f"💰 Реальные заявки: ✅ вариант {variant()} на {mk}, {rt.get('live_size'):g} акц.; "
            f"в стакане: {live}; за сутки {day_pnl(now):+.2f}$"
            + (f"\n⚠️ последняя ошибка: {state['last_error']}" if state["errors"] else ""))
