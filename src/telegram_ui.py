"""
Телеграм: меню 🧪 мейкера (тест без денег).

/menu:
  📊 Статистика — итог теста: сегодня, вчера, 7 дней, всё время, по рынкам и по дням, маркаут, защита
  📤 Файлы      — всё из базы одним zip: исполнения, окна, путь цены, журнал заявок, защита
  ⚙️ Настройки  — рынки 5m/15m, 🪙 монеты, 🧪 варианты правила, размер заявки, цены, окно
                  котирования, перебивать на тик, лимиты окна, 🛡 защита; ✏️ — своё значение сообщением
  💰 Реальные деньги — настоящие лимитки одного варианта (по умолчанию выключено; включение — с подтверждением)
  ⏸ Пауза / ▶️ Включить
Управлять может только чат из TELEGRAM_CHAT_ID.
"""
from __future__ import annotations
import asyncio
import logging
import re
import time

from telegram import Update, InlineKeyboardButton as Btn, InlineKeyboardMarkup
from telegram.ext import Application, CommandHandler, CallbackQueryHandler, ContextTypes, MessageHandler, filters

from config import ALL_COINS, settings
from src import (atr_feed, binance_ws, book_stream, chainlink_feed, live, maker, race, reporting,
                 runtime_state as rt, speed, sports, stats, storage)

log = logging.getLogger("telegram")

_app: Application | None = None
_await: dict = {"kind": None}
TG_TEXT_LIMIT = 4096


def _fit(text: str) -> str:
    return text if len(text) <= TG_TEXT_LIMIT else text[:TG_TEXT_LIMIT - 2].rstrip() + "\n…"


def _menu(*rows) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([list(r) for r in rows])


BACK = Btn("◀️ Назад", callback_data="m")


def mmss(sec: int) -> str:
    sec = int(sec)
    return f"{sec // 60}:{sec % 60:02d}"


# ------------------------------------------------------------------- тексты ----

def markets_text() -> str:
    m = maker.enabled_markets() if rt.get("on") else [(a, t) for a in rt.get("coins") for t in rt.get("tfs")]
    return ", ".join(f"{a.upper()} {t}" for a, t in m) or "ни одного (включи монету и 5m/15m в ⚙️)"


def rule_text() -> str:
    a15, b15 = rt.window("15m")
    a5, b5 = rt.window("5m")
    g = rt.get("guard_atr")
    guard = (f"рывок ≥{g:g} ATR за {rt.get('guard_window'):g} с → снимаю заявки на {rt.get('guard_cooldown'):g} с"
             if g > 0 else "выключена")
    on = maker.enabled_variants()
    k = rt.get("fast_atr")
    fast = (f"рывок Binance ≥{k:g} ATR (у J и L — ≥{maker.fast_k('J'):.2g}) за {rt.get('fast_window'):g} с против "
            f"стороны → снимаю её заявку и не ставлю {rt.get('fast_cool'):g} с; I и J ставят, только если покупателей "
            f"на лучшей цене ≥ {rt.get('imb_min') * 100:.0f}%, K и L — ≥ {maker.imb_min('K') * 100:.0f}%"
            if k > 0 else "выключена")
    return "\n".join([
        "Варианты: " + ("; ".join(maker.variant_text(v) for v in on) if on else "ни одного (🧪 в ⚙️)"),
        f"Заявка: {rt.get('size'):g} акций на сторону (Up и Down), цена {rt.get('min_price'):.2f}–{rt.get('max_price'):.2f}, "
        f"перебивать на тик при спреде ≥2¢: {'✅' if rt.get('improve') else '⏸'}",
        f"Лимит окна: {rt.get('max_shares'):g} акций на сторону, ${rt.get('max_usd'):g} на обе; "
        f"пауза после исполнения: 5m {rt.get('cool5'):g} с, 15m {rt.get('cool15'):g} с",
        f"Когда: 15m — с {mmss(a15)} до {mmss(b15)} до конца; 5m — с {mmss(a5)} до {mmss(b5)}",
        f"🛡 Защита: {guard}",
        f"⚡ Быстрая защита (I, J, K, L, M, N, P, G, H): {fast}; у P пауза после рывка — 10 с",
        f"🪞 Тень реала S: правило {maker.live_variant()}, лимиты и рынки реала",
        lat_line(),
    ])


def lat_line() -> str:
    """Какие задержки биржи берёт тест (v6.8 — у всех вариантов настоящие, с разбросом)."""
    if not maker.real_lat():
        return (f"⏱ Задержки в тесте: заявка {settings.MAKER_LATENCY_SEC:g} с, снятие у ⚡ "
                f"{settings.MAKER_CANCEL_LATENCY_SEC:g} с (PAPER_REAL_LAT выключен)")
    import statistics as st

    def med(kind):
        q = maker.shadow_samples.get(kind)
        src = q if q is not None and len(q) >= 20 else maker.DEFAULT_LAT[kind]
        return st.median(src), q is not None and len(q) >= 20
    parts, fresh = [], False
    for kind, title in (("place", "заявка"), ("cancel", "снятие"), ("cancel_move", "перестановка"),
                        ("cancel_jump", "снятие на рывке")):
        m, f = med(kind)
        fresh = fresh or f
        parts.append(f"{title} {m:.2f} с")
    return ("⏱ Задержки биржи в тесте (у всех вариантов, медианы; каждый раз — случайная из "
            + ("последних замеров реала" if fresh else "замера реала 07.12") + "): " + ", ".join(parts))


def feeds_lines(now: float | None = None) -> list[str]:
    now = time.time() if now is None else now
    coins = rt.get("coins")
    fresh = [a.upper() for a in coins
             if (lambda p: p[0] is not None and p[1] is not None and p[1] <= 10)(chainlink_feed.latest(a, now))]
    out = [f"🔗 Chainlink: {'✅ ' + ', '.join(fresh) if fresh else '❌ нет свежей цены — итог окон будет по Gamma'}",
           atr_feed.status_line(coins, now), binance_ws.status_line(),
           f"📗 Стакан: подписано токенов {len(book_stream._subscribed)}"]
    return out


def main_text(now: float | None = None) -> str:
    now = time.time() if now is None else now
    lines = ["🧪 Мейкер — тест без денег: заявки воображаемые, считаю, исполнились бы они и сколько принесли бы", "",
             f"Статус: {'✅ работает' if rt.get('on') else '⏸ на паузе'}",
             f"Рынки: {markets_text()}", rule_text(), "", live.status_line(now), "", stats.today_line(now)]
    cur = maker.live_lines(now)
    if cur:
        lines += ["", "Сейчас (тест):"] + [f"  {x}" for x in cur]
    lines += [""] + feeds_lines(now)
    return "\n".join(lines)


def main_markup() -> InlineKeyboardMarkup:
    onoff = Btn("⏸ Пауза", callback_data="on") if rt.get("on") else Btn("▶️ Включить", callback_data="on")
    return _menu((Btn("📊 Статистика", callback_data="sta"), Btn("📤 Файлы", callback_data="fx")),
                 (Btn("⚙️ Настройки", callback_data="se"), onoff),
                 (Btn("💰 Реальные деньги", callback_data="lv"), Btn("📶 Скорость", callback_data="sp")),
                 (Btn("🏟 Спорт", callback_data="spo"), Btn("🔄 Обновить", callback_data="m")))


def live_text(head: str = "") -> str:
    v = rt.get("live_variant")
    mk = ", ".join(m.replace(":", " ").upper().replace("M", "m") for m in rt.get("live_markets")) or "ни одного"
    sniper = live.is_sniper()
    about = ("💰 Реальные заявки — НАСТОЯЩИЕ деньги. 🔫 Снайпер: в тот же момент, что бумажный "
             f"{live.variant()}, на рывке Binance покупает выигрывающую сторону по рынку — заявкой FAK с потолком "
             "цены (дороже цены момента рывка не купит, что не исполнилось — отменяется). Платит комиссию тейкера."
             if sniper else
             "💰 Реальные заявки — НАСТОЯЩИЕ деньги. Повторяют один вариант теста настоящими лимитками «только мейкер»: "
             "по рынку бот не покупает никогда.")
    lines = ([head, ""] if head else []) + [about, "",
        live.status_line(),
        f"Вариант: {maker.variant_text(v) if v in maker.VARIANTS else v}",
        f"Рынки: {mk}",
        f"{'Выстрел' if sniper else 'Заявка'} {rt.get('live_size'):g} акций; не больше {rt.get('live_max_shares'):g} акций на сторону и "
        f"${rt.get('live_max_usd'):g} на окно; стоп при убытке ${rt.get('live_day_loss'):g} за сутки",
        "Безопасность: пульс биржи (бот упал — биржа сама снимет заявки за ~10 с), выигрыш погашается сам, "
        "о каждом окне с покупками — сообщение."]
    return "\n".join(lines)


def live_markup() -> InlineKeyboardMarkup:
    on = live.is_on()
    cur = rt.get("live_markets")
    coins = [c for c in ALL_COINS if c in rt.get("coins") or any(m.startswith(c + ":") for m in cur)] or ["btc"]
    mk_btns = [Btn(("✅ " if f"{c}:{t}" in cur else "⏸ ") + f"{c.upper()} {t}", callback_data=f"lv:m:{c}:{t}")
               for c in coins for t in rt.TFS]
    rows = [(Btn("⏸ Выключить реал", callback_data="lv:off"),) if on else (Btn("✅ Включить реал", callback_data="lv:ask"),),
            (Btn(f"Вариант {rt.get('live_variant')} ▸", callback_data="lv:var"),
             Btn("✏️ Размер и лимиты", callback_data="in:live"))]
    for i in range(0, len(mk_btns), 2):
        rows.append(tuple(mk_btns[i:i + 2]))
    rows.append((Btn("🔄 Обновить", callback_data="lv"), BACK))
    return _menu(*rows)


def settings_text(head: str = "") -> str:
    lines = ([head, ""] if head else []) + ["⚙️ Настройки теста", "", f"Рынки: {markets_text()}", rule_text(), "",
                                            "✏️ — прислать своё значение сообщением."]
    return "\n".join(lines)


def settings_markup() -> InlineKeyboardMarkup:
    tfs = rt.get("tfs")
    return _menu(
        (Btn(("✅ " if "5m" in tfs else "⏸ ") + "5m", callback_data="tf:5m"),
         Btn(("✅ " if "15m" in tfs else "⏸ ") + "15m", callback_data="tf:15m"),
         Btn("🪙 Монеты", callback_data="co")),
        (Btn(f"✏️ Размер {rt.get('size'):g} акц.", callback_data="in:size"),
         Btn(f"✏️ Цены {rt.get('min_price'):.2f}–{rt.get('max_price'):.2f}", callback_data="in:price")),
        (Btn("✏️ Окно 15m", callback_data="in:w15"), Btn("✏️ Окно 5m", callback_data="in:w5")),
        (Btn(("✅" if rt.get("improve") else "⏸") + " Перебивать на тик", callback_data="imp"),
         Btn("✏️ Лимиты окна", callback_data="in:lim")),
        (Btn("✏️ Пауза после исполнения", callback_data="in:cool"), Btn("⚡ Быстрая защита", callback_data="in:fst")),
        (Btn("🧪 Варианты", callback_data="va"), Btn("🛡 Защита", callback_data="in:grd")),
        (BACK,),
    )


VARIANT_HELP = {
    "A": "стоим на лучшей цене покупки, при спреде ≥2¢ — на тик лучше; обе стороны (как кошелёк 0x2a54…)",
    "G": "как A + ⚡ быстрая защита: Binance дёрнулся против стороны — её заявка снимается сразу (≈0.2 с), "
         "переставляем каждые 0.3 с (без фильтра почти ничего не даёт)",
    "I": "как G, но сторону не ставим, когда продавцов на лучшей цене заметно больше, чем покупателей "
         "(лидер теста v4)",
    "J": "как I, но ⚡ в 3 раза чувствительнее — снимаем сторону уже при малом ходе Binance против неё "
         "(лидер ночи 07.12)",
    "K": "как I, но ставим, только когда покупателей на лучшей цене явно больше (≥70%)",
    "L": "как J, но ставим, только когда покупателей на лучшей цене явно больше (≥70%) — J и K вместе",
    "M": "как J, но не перебивает цену на тик — встаёт в очередь за другими на лучшей покупке (проверяем: снайпят "
         "ли того, кто один стоит выше всех)",
    "N": "как J, но стоит на тик ниже лучшей покупки — снайперу выгодно только на большом рывке",
    "P": "как J, но после рывка Binance против стороны не ставит её 10 с, а не 2 с (рывки идут пачками)",
    "S": "тень реала: правило реального варианта (сейчас — то, что выбрано в 💰), его лимиты ($8 на окно, 10 "
         "акций на сторону) и только его рынки — с ним сравниваем реальные покупки R",
    "T": "🔫 снайпер (тейкер): Binance рванул ≥0.15 ATR за 1 с — покупаем выигрывающую сторону по цене продажи, "
         "которая была в момент рывка; заявку сводят со стаканом через нашу задержку плюс удержание биржи "
         "(150–250 мс), купим только то, что к этому моменту ещё лежит по этой цене; комиссия тейкера — в цене. "
         "Можно в реал (💰 → Вариант)",
    "U": "🔫 как T, но наша часть задержки 0.05 с (удержание биржи — как есть): верхняя граница, столько дала бы "
         "скорость",
    "V": "🔫 как T, но доплачивает до 2 тиков сверх цены момента рывка — попадает чаще, но дороже",
    "F": "как A, но только сторона-фаворит от 0.60 (в тесте v4 — минус)",
    "H": "как F + ⚡ быстрая защита (в тесте v4 — минус)",
    "C": "только сторона-фаворит (цена ≥ 0.50)",
    "E": "как C, но только во второй части окна (прошло ≥ 40%)",
    "B": "на тик ниже лучшей цены покупки, обе стороны (в первом тесте — минус)",
    "D": "только аутсайдер (в первом тесте — сильный минус)",
}


def variants_text(head: str = "") -> str:
    on = maker.enabled_variants()
    lines = ([head, ""] if head else []) + [
        "🧪 Варианты — параллельные воображаемые боты на одних и тех же рынках, у каждого свои заявки и итог. "
        "Пары для сравнения: A↔I (фильтр покупателей + ⚡), I↔J (⚡ чувствительнее), J↔L (фильтр строже), "
        "S↔R (тест против реала), T↔U (снайпер с нашей скоростью и с идеальной).",
        ""]
    for v, h in VARIANT_HELP.items():
        lines.append(f"{'✅' if v in on else '⏸'} {v} — {h}")
    return "\n".join(lines)


def variants_markup() -> InlineKeyboardMarkup:
    on = maker.enabled_variants()
    btns = [Btn(("✅ " if v in on else "⏸ ") + v, callback_data=f"vt:{v}") for v in VARIANT_HELP]
    return _menu(*[tuple(btns[i:i + 3]) for i in range(0, len(btns), 3)], (Btn("◀️ Настройки", callback_data="se"),))


def coins_text(head: str = "") -> str:
    on = rt.get("coins")
    lines = ([head, ""] if head else []) + [
        "🪙 Монеты — где котировать (✅ — да). Начинаем с BTC; у кошелька 0x2a54… лучше всего BTC и ETH, "
        "BNB — в минусе.", "", "Сейчас: " + (", ".join(c.upper() for c in on) or "ни одной")]
    return "\n".join(lines)


def coins_markup() -> InlineKeyboardMarkup:
    on = rt.get("coins")
    btns = [Btn(("✅ " if c in on else "⏸ ") + c.upper(), callback_data=f"tc:{c}") for c in ALL_COINS]
    return _menu(btns[:4], btns[4:], (Btn("◀️ Настройки", callback_data="se"),))


PROMPTS = {
    "size": "✏️ Размер заявки — акций на сторону (от 5 до 500), например «5» или «10».",
    "price": "✏️ Цены покупки — от и до, например «0.10-0.95» или в центах «10 95».",
    "w15": "✏️ Окно котирования 15m — сколько осталось до конца окна: с и по, например «15:00-4:00» "
           "(мин:сек) или в секундах «900-240».",
    "w5": "✏️ Окно котирования 5m — например «5:00-1:30» или «300-90».",
    "lim": "✏️ Лимиты на одно окно: акций на сторону и $ на обе стороны, например «40 30».",
    "cool": "✏️ Пауза после исполнения на стороне — секунд для 5m и для 15m, например «30 60». «0 0» — без паузы.",
    "live": "✏️ 💰 Реальные заявки: акций в заявке (от 5), максимум акций на сторону, максимум $ на окно и стоп по "
            "убытку за сутки ($), например «5 10 8 10».",
    "grd": "✏️ 🛡 Защита: рывок во сколько ATR, за сколько секунд и на сколько секунд снимать заявки — "
           "например «0.5 3 5». «0» — выключить.",
    "fst": "✏️ ⚡ Быстрая защита (G, I, J, K, H): рывок Binance во сколько ATR (у J — втрое меньше), за сколько "
           "секунд, на сколько секунд снимать сторону и (4-е число, по желанию) доля покупателей для I и J — например "
           "«0.15 1 2 0.4». «0» — выключить.",
}


def current(kind: str) -> str:
    a15, b15 = rt.window("15m")
    a5, b5 = rt.window("5m")
    return {"size": f"{rt.get('size'):g}", "price": f"{rt.get('min_price'):.2f}-{rt.get('max_price'):.2f}",
            "w15": f"{mmss(a15)}-{mmss(b15)}", "w5": f"{mmss(a5)}-{mmss(b5)}",
            "lim": f"{rt.get('max_shares'):g} акций, ${rt.get('max_usd'):g}",
            "cool": f"5m {rt.get('cool5'):g} с, 15m {rt.get('cool15'):g} с",
            "live": (f"{rt.get('live_size'):g} акций, до {rt.get('live_max_shares'):g} на сторону, "
                     f"${rt.get('live_max_usd'):g} на окно, стоп ${rt.get('live_day_loss'):g}"),
            "grd": (f"{rt.get('guard_atr'):g} ATR за {rt.get('guard_window'):g} с, пауза {rt.get('guard_cooldown'):g} с"
                    if rt.get("guard_atr") > 0 else "выключена"),
            "fst": (f"{rt.get('fast_atr'):g} ATR за {rt.get('fast_window'):g} с, пауза {rt.get('fast_cool'):g} с, "
                    f"покупателей для I и J ≥ {rt.get('imb_min'):g}" if rt.get("fast_atr") > 0 else "выключена")
            }.get(kind, "")


def prompt_text(kind: str) -> str:
    return PROMPTS[kind] + f"\nСейчас: {current(kind)}."


# ----------------------------------------------------------- разбор ввода ----

_NUM = r"\d+(?:[.,]\d+)?"


def numbers(text: str) -> list[float]:
    return [float(x.replace(",", ".")) for x in re.findall(_NUM, text or "")]


def parse_secs(text: str) -> list[int]:
    out = []
    for tok in re.findall(r"\d+:\d{1,2}|\d+", text or ""):
        if ":" in tok:
            m, s = tok.split(":")
            out.append(int(m) * 60 + int(s))
        else:
            out.append(int(tok))
    return out


def apply_input(kind: str, text: str) -> str:
    """Своё значение → строка-итог. ValueError — с понятной причиной."""
    if kind == "size":
        v = numbers(text)
        if not v or not (5 <= v[0] <= 500):
            raise ValueError("нужно число от 5 до 500")
        rt.set("size", v[0])
        return f"✅ Размер заявки: {v[0]:g} акций."
    if kind == "price":
        v = numbers(text)
        if len(v) < 2:
            raise ValueError("нужно два числа — от и до")
        lo, hi = sorted(v[:2])
        if hi > 1:
            lo, hi = lo / 100, hi / 100
        if not (0.01 <= lo < hi <= 0.99):
            raise ValueError("цены — от 0.01 до 0.99, «от» меньше «до»")
        rt.set("min_price", round(lo, 4))
        rt.set("max_price", round(hi, 4))
        return f"✅ Цены покупки: {lo:.2f}–{hi:.2f}."
    if kind in ("w15", "w5"):
        tf, full = ("15m", 900) if kind == "w15" else ("5m", 300)
        v = parse_secs(text)
        if len(v) < 2:
            raise ValueError("нужно два значения — с и по")
        a, b = max(v[:2]), min(v[:2])
        if not (0 <= b < a <= full):
            raise ValueError(f"оба значения — от 0 до {mmss(full)}, «с» больше «по»")
        rt.set("w15_from" if tf == "15m" else "w5_from", a)
        rt.set("w15_to" if tf == "15m" else "w5_to", b)
        return f"✅ Окно {tf}: с {mmss(a)} до {mmss(b)} до конца."
    if kind == "lim":
        v = numbers(text)
        if len(v) < 2 or not (5 <= v[0] <= 10000) or not (1 <= v[1] <= 100000):
            raise ValueError("нужно два числа: акций на сторону (от 5) и $ на окно (от 1)")
        rt.set("max_shares", v[0])
        rt.set("max_usd", v[1])
        return f"✅ Лимиты окна: {v[0]:g} акций на сторону, ${v[1]:g} на обе."
    if kind == "cool":
        v = numbers(text)
        if len(v) < 2 or not (0 <= v[0] <= 300 and 0 <= v[1] <= 900):
            raise ValueError("нужно два числа: для 5m (0–300 с) и для 15m (0–900 с)")
        rt.set("cool5", v[0])
        rt.set("cool15", v[1])
        return f"✅ Пауза после исполнения: 5m {v[0]:g} с, 15m {v[1]:g} с."
    if kind == "live":
        v = numbers(text)
        if len(v) < 4:
            raise ValueError("нужно четыре числа: акций в заявке, акций на сторону, $ на окно, стоп $ за сутки")
        size, mx, usd, stop = v[:4]
        if not (5 <= size <= 200 and size <= mx <= 2000 and 1 <= usd <= 5000 and 0 <= stop <= 10000):
            raise ValueError("заявка от 5 акций, на сторону — не меньше заявки, $ на окно — от 1, стоп — от 0")
        for k, val in (("live_size", size), ("live_max_shares", mx), ("live_max_usd", usd), ("live_day_loss", stop)):
            rt.set(k, val)
        return f"✅ 💰 Заявка {size:g} акций, до {mx:g} на сторону, ${usd:g} на окно, стоп ${stop:g} за сутки."
    if kind == "grd":
        v = numbers(text)
        if not v:
            raise ValueError("нужно число, например «0.5 3 5», или «0»")
        if v[0] <= 0:
            rt.set("guard_atr", 0.0)
            return "✅ 🛡 Защита выключена."
        k = v[0]
        win = v[1] if len(v) > 1 else rt.get("guard_window")
        cool = v[2] if len(v) > 2 else rt.get("guard_cooldown")
        if not (0.05 <= k <= 20 and 0.5 <= win <= 60 and 0 <= cool <= 600):
            raise ValueError("ATR — от 0.05 до 20, секунды рывка — от 0.5 до 60, пауза — до 600 с")
        rt.set("guard_atr", k)
        rt.set("guard_window", win)
        rt.set("guard_cooldown", cool)
        return f"✅ 🛡 Защита: рывок ≥{k:g} ATR за {win:g} с → снимаю заявки на {cool:g} с."
    if kind == "fst":
        v = numbers(text)
        if not v:
            raise ValueError("нужно число, например «0.15 1 2 0.4», или «0»")
        if v[0] <= 0:
            rt.set("fast_atr", 0.0)
            return "✅ ⚡ Быстрая защита выключена."
        k = v[0]
        win = v[1] if len(v) > 1 else rt.get("fast_window")
        cool = v[2] if len(v) > 2 else rt.get("fast_cool")
        imb = v[3] if len(v) > 3 else rt.get("imb_min")
        if not (0.02 <= k <= 5 and 0.2 <= win <= 10 and 0 <= cool <= 60 and 0 <= imb <= 0.9):
            raise ValueError("ATR — от 0.02 до 5, секунды рывка — от 0.2 до 10, пауза — до 60 с, доля покупателей — 0–0.9")
        for key, val in (("fast_atr", k), ("fast_window", win), ("fast_cool", cool), ("imb_min", imb)):
            rt.set(key, val)
        return (f"✅ ⚡ Быстрая защита: рывок ≥{k:g} ATR (J — ≥{k / 3:.2g}) за {win:g} с → снимаю сторону на "
                f"{cool:g} с; I и J ставят при покупателях ≥ {imb:g}.")
    raise ValueError("неизвестная настройка")


def handle_text(text: str) -> tuple[str, InlineKeyboardMarkup]:
    kind = _await.get("kind")
    if not kind:
        return main_text(), main_markup()
    back = "lv" if kind == "live" else "se"
    try:
        head = apply_input(kind, text)
    except ValueError as exc:
        return f"⚠️ {exc}\n\n" + prompt_text(kind), _menu((Btn("❌ Отмена", callback_data=back),))
    _await["kind"] = None
    if kind == "live":
        return live_text(head), live_markup()
    return settings_text(head), settings_markup()


# ---------------------------------------------------------------- кнопки ----

async def handle(data: str) -> tuple[str, InlineKeyboardMarkup]:
    """Нажатие кнопки → (текст, кнопки) экрана."""
    parts = data.split(":")
    cmd = parts[0]
    if cmd != "in":
        _await["kind"] = None
    if cmd == "sta":
        # v7.1: считаем в отдельном потоке — иначе на секунды замирает весь бот (и реал, и замеры)
        txt = await asyncio.get_running_loop().run_in_executor(None, stats.stats_text)
        return txt, _menu((Btn("🔄 Обновить", callback_data="sta"), BACK))
    if cmd == "sp":
        head = ""
        if len(parts) > 1 and parts[1] == "probe":
            rt.set("probe_on", not rt.get("probe_on"))
            head = ("🧪 Пробные заявки включены: на рывках (не чаще раза в 10 с) и раз в 30 с спокойно бот отправляет "
                    "покупку по 0.01 — она не исполняется, денег не тратит — и меряет, где теряется время. Нужен ключ "
                    "кошелька (как для реала), реал включать не надо." if rt.get("probe_on")
                    else "🧪 Пробные заявки выключены.") + "\n\n"
        res, g = await asyncio.gather(speed.ping_clob(), speed.geo(), return_exceptions=True)
        if isinstance(res, Exception):
            log.warning("Замер скорости: %s", res)
            res = None
        if isinstance(g, Exception):
            log.warning("Страна сервера: %s", g)
            g = None
        lt = "\n".join(x for x in (live.latency_text(), live.stream_text()) if x)
        rc = "\n\n".join(x for x in (live.probe_text(), race.text(), maker.snipe_text(), maker.hold_text()) if x)
        pb = "🧪 Пробные заявки: выключить" if rt.get("probe_on") else "🧪 Пробные заявки: включить"
        return (head + speed.text(res, lt, geo_info=g, geo_tried=True) + (f"\n\n{rc}" if rc else ""),
                _menu((Btn(pb, callback_data="sp:probe"),), (Btn("🔄 Замерить ещё", callback_data="sp"), BACK)))
    if cmd == "spo":
        head = ""
        if len(parts) > 1 and parts[1] == "on":
            rt.set("sport_on", not rt.get("sport_on"))
            head = ("▶️ Сбор данных по матчам включён." if rt.get("sport_on") else
                    "⏸ Сбор данных по матчам выключен.") + "\n\n"
        btn = Btn("⏸ Остановить сбор" if rt.get("sport_on") else "▶️ Включить сбор", callback_data="spo:on")
        return head + sports.text(), _menu((btn,), (Btn("🔄 Обновить", callback_data="spo"), BACK))
    if cmd == "fx":
        try:
            n = await reporting.send_files(send_document)
            head = f"📤 Отправил {n} файл(а) — перешли их мне в чат для разбора."
        except Exception as exc:  # noqa: BLE001
            log.warning("Файлы не ушли: %s", exc)
            head = f"⚠️ Файлы не ушли: {exc}"[:300]
        return head + "\n\n" + main_text(), main_markup()
    if cmd == "on":
        rt.set("on", not rt.get("on"))
        if not rt.get("on"):
            maker.cancel_all(note="пауза")
        return main_text(), main_markup()
    if cmd == "se":
        return settings_text(), settings_markup()
    if cmd == "co":
        return coins_text(), coins_markup()
    if cmd == "tc" and len(parts) == 2 and parts[1] in ALL_COINS:
        c = parts[1]
        coins = list(rt.get("coins"))
        if c in coins:
            coins.remove(c)
            maker.cancel_all(c, note="монета выключена")
            head = f"⏸ {c.upper()} — не котирую."
        else:
            coins.append(c)
            head = f"✅ {c.upper()} — котирую."
        rt.set("coins", [x for x in ALL_COINS if x in coins])
        return coins_text(head), coins_markup()
    if cmd == "tf" and len(parts) == 2 and parts[1] in rt.TFS:
        tfs = list(rt.get("tfs"))
        if parts[1] in tfs:
            tfs.remove(parts[1])
        else:
            tfs.append(parts[1])
        rt.set("tfs", [t for t in rt.TFS if t in tfs])
        return settings_text(), settings_markup()
    if cmd == "imp":
        rt.set("improve", not rt.get("improve"))
        return settings_text(), settings_markup()
    if cmd == "va":
        return variants_text(), variants_markup()
    if cmd == "vt" and len(parts) == 2 and parts[1] in maker.VARIANTS:
        v = parts[1]
        cur = list(rt.get("variants"))
        if v in cur:
            cur.remove(v)
            head = f"⏸ Вариант {v} выключен."
        else:
            cur.append(v)
            head = f"✅ Вариант {v} включён."
        rt.set("variants", [x for x in maker.VARIANTS if x in cur])
        return variants_text(head), variants_markup()
    if cmd == "lv":
        sub = parts[1] if len(parts) > 1 else ""
        if sub == "ask":
            mk = ", ".join(rt.get("live_markets")) or "—"
            what = "🔫 СНАЙПЕР (покупки по рынку, с комиссией)" if live.is_sniper() else "мейкер"
            return (f"💰 Точно включить РЕАЛЬНЫЕ заявки? Вариант {rt.get('live_variant')} — {what}, рынки {mk}, "
                    f"{rt.get('live_size'):g} акций в заявке, до ${rt.get('live_max_usd'):g} на окно, "
                    f"стоп при убытке ${rt.get('live_day_loss'):g} за сутки."), _menu(
                (Btn("💰 Да, включить", callback_data="lv:on"), Btn("❌ Отмена", callback_data="lv")))
        if sub == "on":
            return live_text(await live.enable()), live_markup()
        if sub == "off":
            await live.disable("выключено кнопкой")
            return live_text("⏸ Реальные заявки выключены, заявки сняты."), live_markup()
        if sub == "var":
            vs = list(live.LIVE_VARIANTS)
            cur = rt.get("live_variant")
            rt.set("live_variant", vs[(vs.index(cur) + 1) % len(vs)] if cur in vs else vs[0])
            return live_text(), live_markup()
        if sub == "m" and len(parts) == 4 and parts[2] in ALL_COINS and parts[3] in rt.TFS:
            m = f"{parts[2]}:{parts[3]}"
            cur = list(rt.get("live_markets"))
            cur.remove(m) if m in cur else cur.append(m)
            rt.set("live_markets", cur)
            return live_text(), live_markup()
        return live_text(), live_markup()
    if cmd == "in" and len(parts) == 2 and parts[1] in PROMPTS:
        _await["kind"] = parts[1]
        back = "lv" if parts[1] == "live" else "se"
        return prompt_text(parts[1]), _menu((Btn("❌ Отмена", callback_data=back),))
    return main_text(), main_markup()


# --------------------------------------------------------------- телеграм ----

def _owner_chat_id() -> int | None:
    try:
        return int(str(settings.TELEGRAM_CHAT_ID).strip())
    except (TypeError, ValueError):
        return None


def _is_owner(update: Update) -> bool:
    owner = _owner_chat_id()
    if owner is None:
        return True
    chat = getattr(update, "effective_chat", None)
    return chat is not None and getattr(chat, "id", None) == owner


async def _cmd_menu(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not _is_owner(update):
        return
    _await["kind"] = None
    await update.message.reply_text(_fit(main_text()), reply_markup=main_markup())


async def _cmd_stats(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not _is_owner(update):
        return
    await update.message.reply_text(_fit(stats.stats_text()))


async def _cmd_files(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not _is_owner(update):
        return
    n = await reporting.send_files(send_document)
    await update.message.reply_text(f"📤 Отправил {n} файл(а).")


async def _on_text(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not _is_owner(update) or update.message is None:
        return
    text, markup = handle_text(update.message.text or "")
    await update.message.reply_text(_fit(text), reply_markup=markup)


async def _on_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    if not _is_owner(update):
        return
    text, markup = await handle(query.data or "m")
    try:
        await query.edit_message_text(_fit(text), reply_markup=markup)
    except Exception as exc:  # noqa: BLE001 — «message is not modified» при повторном нажатии
        if "not modified" not in str(exc).lower():
            raise


def build_app() -> Application:
    global _app
    _app = Application.builder().token(settings.TELEGRAM_BOT_TOKEN).build()
    for name in ("start", "menu", "status"):
        _app.add_handler(CommandHandler(name, _cmd_menu))
    _app.add_handler(CommandHandler("stats", _cmd_stats))
    _app.add_handler(CommandHandler("files", _cmd_files))
    _app.add_handler(CallbackQueryHandler(_on_callback))
    _app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, _on_text))
    return _app


def startup_text() -> str:
    lines = ["🤖 Мейкер запущен — 🧪 тест без денег (ни одного реального ордера).",
             f"Рынки: {markets_text()}", rule_text()]
    if not (settings.POLY_PRIVATE_KEY or settings.POLY_API_KEY):
        lines.append("⚠️ Нет POLY_PRIVATE_KEY / POLY_API_KEY — основной поток цен Chainlink (PolyBolt) не запустится, "
                     "работаю на запасном (RTDS). Ключ нужен только для чтения цены, ордеров бот не шлёт.")
    if storage.DB_WAS_NEW:
        lines.append(f"⚠️ База создана заново ({settings.DB_PATH}). Чтобы статистика теста не пропадала при деплое, "
                     "подключи постоянный том (Persistent Storage) на /app/data.")
    lines.append(live.status_line())
    lines.append("/menu — управление, /stats — статистика, /files — файлы.")
    return "\n".join(lines)


async def notify(text: str) -> None:
    if not settings.TELEGRAM_BOT_TOKEN or not settings.TELEGRAM_CHAT_ID or _app is None:
        return
    await _app.bot.send_message(chat_id=settings.TELEGRAM_CHAT_ID, text=_fit(text))


async def send_document(path: str, caption: str | None) -> None:
    if not settings.TELEGRAM_BOT_TOKEN or not settings.TELEGRAM_CHAT_ID or _app is None:
        return
    with open(path, "rb") as f:
        await _app.bot.send_document(chat_id=settings.TELEGRAM_CHAT_ID, document=f, caption=caption,
                                     read_timeout=120, write_timeout=120)
