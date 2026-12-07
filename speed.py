"""
📶 Скорость: где теряются миллисекунды.

  - запрос к бирже Polymarket (REST, через то же соединение, что и заявки): холодный (с рукопожатием)
    и дальше — сколько идёт обычный запрос; для сравнения рядом с биржей (Лондон, AWS eu-west-2) это 1–2 мс;
  - насколько поздно к нам приходит стакан/сделки Polymarket (их отметка времени → наше получение);
  - насколько поздно приходят сделки Binance (время сделки → наше получение);
  - задержка цикла самого бота (успевает ли процессор: шаг должен идти вовремя);
  - задержки реальных заявок (от решения до ответа биржи) — если реал включали.
Отставания потоков включают и разницу часов сервера и биржи (обычно единицы мс при синхронизации времени).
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
last_ping: dict = {}


def _now() -> float:
    return time.time()


def on_pm_book(_asset, recv_ms, server_ms) -> None:
    if server_ms:
        _pm_lag.append(recv_ms - server_ms)


def on_pm_trade(_asset, _price, _size, _side, server_ms, recv_ms) -> None:
    if server_ms:
        _pm_lag.append(recv_ms - server_ms)


def on_binance(_asset, _price, ts) -> None:
    _bn_lag.append((_now() - ts) * 1000.0)


async def loop_probe(step: float = 0.05) -> None:
    """Просим проснуться через 50 мс и меряем, насколько опоздали: так видно, не перегружен ли бот."""
    while True:
        t0 = time.perf_counter()
        await asyncio.sleep(step)
        _loop_lag.append(max(0.0, (time.perf_counter() - t0 - step) * 1000.0))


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
    lines += ["", "Сервера биржи — в Лондоне (AWS eu-west-2). Ближайшие к ним страны Polymarket закрыл: Великобритания, "
              "Германия, Франция, Бельгия, Польша, Италия (через API — только закрывать позиции), Нидерланды и Ирландия "
              "(в справке — полностью). Самый быстрый разрешённый путь — колокация в eu-west-2: Polymarket даёт её "
              "тем, кто торгует своим счётом и прошёл KYC (форма в docs.polymarket.com → Geoblock)."]
    return "\n".join(lines)
