"""
📶 Скорость: где теряются миллисекунды.

  - запрос к бирже Polymarket (REST, через то же соединение, что и заявки): холодный (с рукопожатием)
    и дальше — сколько идёт обычный запрос; для сравнения рядом с биржей (Лондон, AWS eu-west-2) это 1–2 мс;
  - насколько поздно к нам приходит стакан/сделки Polymarket (их отметка времени → наше получение);
  - насколько поздно приходят сделки Binance (время сделки → наше получение);
  - задержка цикла самого бота (успевает ли процессор: шаг должен идти вовремя);
  - задержки реальных заявок (от решения до ответа биржи) — если реал включали.
Отставания потоков включают и разницу часов сервера и биржи (обычно единицы мс при синхронизации времени).

v7.1 — «где наша секунда»: всё то же отдельно на рывках Binance (2 с после хода ≥ 0.15 ATR за 1 с — тогда и
решается, успеем или нет) и в спокойное время. Плюс 🧪 пробные заявки (live.py): FAK-покупка по 0.01 — дешевле
любой продажи, поэтому не исполняется и биржа её не держит; время делим на «ждали, пока бот освободится»,
«подготовка и подпись» и «сеть и биржа». Выстрелы реала делим так же (у них к бирже добавляется её удержание).
"""
from __future__ import annotations
import asyncio
import os
import statistics
import time
from collections import deque

import httpx

CLOB_URL = os.getenv("PM_CLOB_URL", "https://clob.polymarket.com").rstrip("/")
GEO_URL = os.getenv("PM_GEO_URL", "https://polymarket.com/api/geoblock")

# Ограничения Polymarket по стране IP (docs.polymarket.com → Geographic Restrictions и help.polymarket.com →
# Geographic Restrictions; списки меняются):
API_BLOCKED = {"IR", "SY", "CU", "KP"}                                       # совсем
API_CLOSE_ONLY = {"AR", "AU", "BY", "BE", "BI", "BR", "CF", "CD", "ET", "FR", "DE", "IQ", "IT", "LB", "LY", "MM",
                  "NZ", "NI", "PL", "RU", "SG", "SO", "SK", "SS", "SD", "TW", "TH", "GB", "US", "UM", "VE", "YE",
                  "ZW"}                                                        # через API — только закрывать
# В документации API у этих стран закрыт только сайт, но в справке Polymarket (ноябрь 2026) они — в списке полностью
# закрытых, а правила там — по тому, где находишься. Реал отсюда не запускаем: аккаунт могут перевести в «только закрывать».
SITE_ONLY = {"IE", "JP", "MT", "NL", "KR"}

_pm_lag: deque = deque(maxlen=3000)      # мс: получили − отметка Polymarket
_bn_lag: deque = deque(maxlen=3000)      # мс: получили − время сделки Binance
_loop_lag: deque = deque(maxlen=3000)    # мс: на сколько шаг проснулся позже, чем просил
foreign: set = set()                     # токены не крипты (🏟 рынки матчей) — в замер потока Polymarket не берём
last_ping: dict = {}
# v7.1: то же отдельно на рывке (j) и в спокойное время (c)
JUMP_HOLD_SEC = 2.0                      # после хода ≥ JUMP_K ATR за 1 с — «рывок» столько секунд
JUMP_K = 0.15
_jump = {"until": 0.0, "n": 0}
lags = {k: {"j": deque(maxlen=3000), "c": deque(maxlen=3000)} for k in ("pm", "bn", "loop")}
# 🧪 пробные заявки и 🔫 выстрелы реала: (ждали бота, подготовка и подпись, сеть и биржа, всего), с
parts = {k: {"j": deque(maxlen=300), "c": deque(maxlen=300)} for k in ("probe", "shot")}


def _now() -> float:
    return time.time()


def reset() -> None:
    """Для тестов."""
    _jump.update(until=0.0, n=0)
    for d in (*lags.values(), *parts.values()):
        for q in d.values():
            q.clear()
    for q in (_pm_lag, _bn_lag, _loop_lag):
        q.clear()


def mark_jump(now: float) -> bool:
    """Binance рванул (maker.on_binance): следующие JUMP_HOLD_SEC секунд замеры идут в «рывок».
    True — это начало нового рывка (а не продолжение текущего)."""
    onset = now >= _jump["until"]
    if onset:
        _jump["n"] += 1
    _jump["until"] = now + JUMP_HOLD_SEC
    return onset


def in_jump(now: float | None = None) -> bool:
    return (_now() if now is None else now) < _jump["until"]


def _add(kind: str, v: float, now: float | None = None) -> None:
    lags[kind]["j" if in_jump(now) else "c"].append(v)


def add_parts(kind: str, wait: float, sign: float, net: float, jump: bool) -> None:
    """🧪 / 🔫: (ждали бота, подготовка и подпись, сеть и биржа) в секундах."""
    parts[kind]["j" if jump else "c"].append((wait, sign, net, wait + sign + net))


def on_pm_book(_asset, recv_ms, server_ms) -> None:
    if server_ms and _asset not in foreign:
        _pm_lag.append(recv_ms - server_ms)
        _add("pm", recv_ms - server_ms, recv_ms / 1000.0)


def on_pm_trade(_asset, _price, _size, _side, server_ms, recv_ms) -> None:
    if server_ms and _asset not in foreign:
        _pm_lag.append(recv_ms - server_ms)
        _add("pm", recv_ms - server_ms, recv_ms / 1000.0)


def on_binance(_asset, _price, ts) -> None:
    now = _now()
    _bn_lag.append((now - ts) * 1000.0)
    _add("bn", (now - ts) * 1000.0, now)


async def loop_probe(step: float = 0.05) -> None:
    """Просим проснуться через 50 мс и меряем, насколько опоздали: так видно, не перегружен ли бот."""
    while True:
        t0 = time.perf_counter()
        await asyncio.sleep(step)
        v = max(0.0, (time.perf_counter() - t0 - step) * 1000.0)
        _loop_lag.append(v)
        _add("loop", v)


def _q(xs, p: float) -> float:
    s = sorted(xs)
    return s[min(len(s) - 1, int(p * len(s)))]


def summary(xs) -> str:
    xs = list(xs)
    if not xs:
        return "нет данных"
    return f"медиана {statistics.median(xs):.0f} мс, у 10% хуже {_q(xs, 0.9):.0f} мс"


async def _get(client, path: str) -> float:
    t0 = time.perf_counter()
    r = await client.get(CLOB_URL + path)
    r.raise_for_status()
    return (time.perf_counter() - t0) * 1000.0


async def ping_clob(n: int = 10, client=None) -> dict:
    """Холодный запрос (новое соединение) и n обычных — к публичному /time биржи, без заявок."""
    if client is None:
        async with httpx.AsyncClient(timeout=5.0) as c:
            return await _ping(c, n)
    return await _ping(client, n)


async def _ping(c, n: int) -> dict:
    cold = await _get(c, "/time")
    warm = [await _get(c, "/time") for _ in range(n)]
    res = dict(cold=cold, median=statistics.median(warm), min=min(warm), max=max(warm), ts=_now())
    last_ping.clear()
    last_ping.update(res)
    return res


async def geo(client=None) -> dict:
    """Страна IP сервера глазами Polymarket (их же проверка)."""
    if client is None:
        async with httpx.AsyncClient(timeout=5.0) as c:
            r = await c.get(GEO_URL)
    else:
        r = await client.get(GEO_URL)
    r.raise_for_status()
    return r.json()


def restricted(g: dict | None) -> str:
    """Почему реал с этого сервера включать нельзя ("" — можно). Ответ самой Polymarket (blocked) важнее списков."""
    if not g:
        return ""
    cc = str(g.get("country") or "?").upper()
    if cc in API_BLOCKED:
        return "заблокирована полностью — торговать отсюда нельзя"
    if cc in API_CLOSE_ONLY:
        return "через API можно только закрывать позиции — новые заявки биржа не примет"
    if cc in SITE_ONLY:
        return "в справке Polymarket страна закрыта полностью — реал отсюда не запускаем"
    if g.get("blocked") is True:
        return "Polymarket отвечает, что с этого адреса ставить заявки нельзя"
    return ""


def geo_text(g: dict | None) -> str:
    if not g:
        return "Страна сервера для Polymarket: не получилось узнать"
    cc = str(g.get("country") or "?").upper()
    why = restricted(g)
    st = f"⛔ {why}" if why else "✅ ограничений нет"
    return f"Страна сервера для Polymarket: {cc} — {st}"


def verdict(ms: float) -> str:
    if ms < 10:
        return "✅ рядом с биржей"
    if ms < 40:
        return "🙂 близко (Европа)"
    if ms < 120:
        return "⚠️ далеко — рядом с биржей запрос идёт 1–2 мс"
    return "❌ очень далеко — рядом с биржей запрос идёт 1–2 мс"


def _ms(xs, p: float = 0.5) -> str:
    return f"{_q(xs, p):.0f}" if xs else "—"


def table() -> list[tuple]:
    """Для 📤 (speed.csv): что, когда (рывок / спокойно), замеров, 10%, медиана, 90%, максимум — мс."""
    rows = []

    def add(kind, mode, xs):
        xs = sorted(xs)
        if xs:
            rows.append((kind, mode, len(xs), round(_q(xs, 0.1), 1), round(_q(xs, 0.5), 1), round(_q(xs, 0.9), 1),
                         round(xs[-1], 1)))
    for kind in ("loop", "pm", "bn"):
        for mode, q in lags[kind].items():
            add(kind, "рывок" if mode == "j" else "спокойно", q)
    for kind in ("probe", "shot"):
        for mode, q in parts[kind].items():
            for i, part in enumerate(("ждали бота", "подпись", "сеть и биржа", "всего")):
                add(f"{kind}:{part}", "рывок" if mode == "j" else "спокойно", [x[i] * 1000 for x in q])
    return rows


def where_text() -> str:
    """⏱ Где наша секунда: рывок / спокойно (медиана, у 10% хуже)."""
    def pair(kind):
        j, c = lags[kind]["j"], lags[kind]["c"]
        return f"{_ms(j)} ({_ms(j, 0.9)}) / {_ms(c)} ({_ms(c, 0.9)}) мс"
    lines = [f"⏱ Где наша секунда — на рывке / спокойно, медиана (у 10% хуже); рывков: {_jump['n']}",
             f"  бот опаздывает проснуться (занят): {pair('loop')}",
             f"  стакан Polymarket приходит через: {pair('pm')} (по часам биржи)",
             f"  сделки Binance приходят через: {pair('bn')}"]

    def row(kind, title):
        out = []
        for m in ("j", "c"):
            xs = list(parts[kind][m])
            if not xs:
                out.append("—")
                continue
            med = [statistics.median(x[i] for x in xs) * 1000 for i in range(4)]
            out.append(f"ждали бота {med[0]:.0f} + подпись {med[1]:.0f} + сеть и биржа {med[2]:.0f} = {med[3]:.0f} мс "
                       f"(замеров {len(xs)})")
        if out == ["—", "—"]:
            return None
        return f"  {title}: на рывке — {out[0]}; спокойно — {out[1]}"
    for kind, title in (("probe", "🧪 пробная заявка (не исполняется, без удержания)"),
                        ("shot", "🔫 выстрелы реала (с удержанием биржи)")):
        r = row(kind, title)
        if r:
            lines.append(r)
    return "\n".join(lines)


def text(ping: dict | None, live_lat: str = "", geo_info: dict | None = None, geo_tried: bool = False) -> str:
    lines = ["📶 Скорость бота"]
    if geo_info or geo_tried:
        lines.append(geo_text(geo_info))
    if ping:
        lines.append(f"Запрос к бирже Polymarket: обычный {ping['median']:.0f} мс (от {ping['min']:.0f} до "
                     f"{ping['max']:.0f}), первый с рукопожатием {ping['cold']:.0f} мс — {verdict(ping['median'])}")
    else:
        lines.append("Запрос к бирже Polymarket: не получилось измерить")
    lines += [f"Стакан и сделки Polymarket приходят с опозданием: {summary(_pm_lag)}",
              f"Сделки Binance приходят с опозданием: {summary(_bn_lag)}",
              f"Задержка цикла бота (процессор): {summary(_loop_lag)}"]
    if live_lat:
        lines.append("Реальные заявки, от решения до ответа биржи — " + live_lat.replace("⏱ биржа: ", ""))
    lines += ["", where_text()]
    lines += ["", "Сервера биржи — в Лондоне (AWS eu-west-2). Ближайшие к ним страны Polymarket закрыл: Великобритания, "
              "Германия, Франция, Бельгия, Польша, Италия (через API — только закрывать позиции), Нидерланды и Ирландия "
              "(в справке — полностью). Самый быстрый разрешённый путь — колокация в eu-west-2: Polymarket даёт её "
              "тем, кто торгует своим счётом и прошёл KYC (форма в docs.polymarket.com → Geoblock)."]
    return "\n".join(lines)
