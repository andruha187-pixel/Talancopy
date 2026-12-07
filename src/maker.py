"""
🧪 Мейкер (тест без денег): держим лимитные заявки на покупку сторон рынков Up/Down
и считаем, какие из них исполнились бы и сколько бы это принесло.

Несколько вариантов сразу. На одних и тех же рынках и данных параллельно работают независимые
«воображаемые боты» — у каждого свои заявки, исполнения и итог:
  A — на лучшей цене покупки (при спреде ≥ 2 тика — на тик лучше), обе стороны (как кошелёк 0x2a54…);
  C — как A, только сторона-фаворит (цена ≥ 0.50);
  E — как C, но только во второй части окна (прошло ≥ 40% окна);
  F — как C, но фаворит от 0.60 (без зоны «монетки» 0.50–0.59);
  B — на тик ниже лучшей и D — только аутсайдер: были в первом тесте (ночь на 06.12), оба в минусе,
      по умолчанию выключены.

Общие правила (кнопками ⚙️): размер заявки, пределы цены, окно котирования (15m: 15:00 → 4:00 до конца,
5m: 5:00 → 1:30), лимиты окна (акций на сторону, $ на обе) — у каждого варианта свои; после исполнения
на стороне — пауза (5m 30 с, 15m 60 с), чтобы покупки шли по всему окну, а не кончались лимитом в первую
минуту; переставляем не чаще раза в MAKER_REQUOTE_SEC; заявка «встаёт» через MAKER_LATENCY_SEC
(задержка сети) и встаёт В КОНЕЦ очереди на своей цене.

Когда заявка исполнилась бы (консервативно):
  - сделка на рынке ниже нашей цены — продавец прошёл через наш уровень: исполнены на объём сделки;
  - сделка ровно по нашей цене — сначала съедается очередь перед нами, потом мы;
  - очередь перед нами только уменьшается: отмены считаем позади нас; уровень стал меньше
    нашей очереди — очередь = уровень;
  - «продавец встал в стакане по нашей цене» — по умолчанию НЕ считаем: если мы перебили цену, а
    продажа опустилась до нашей, чаще это другой мейкер, и в жизни сделки не было бы (MAKER_CROSS_FILL).
Сделки по токену Down переводим в цену Up (1 − p): стаканы Up и Down зеркальные.

🔫 Снайперы T/U/V (v6.9) — тейкеры, а не мейкеры: Binance за fast_window ушёл на ≥ 0.15 ATR — покупаем
выигрывающую сторону по лучшей продаже, которая была в стакане в момент решения (лимит = она + snipe_slip
тиков). Сводят выстрел со стаканом через задержку: T, V — случайная из настоящих выстрелов реала (в них уже
есть удержание биржи), пока их < 20 — наше снятие на рывке + удержание тейкера (v7.0: биржа держит такую заявку
takerDelayMs рынка, 150–250 мс); U — 0.05 с + удержание. Покупаем только то, что к этому моменту ещё лежит в
стакане не дороже лимита. Комиссия тейкера (fee × p × (1 − p) на акцию) — в цене покупки: маркаут и итог чистые.
💰 Реал может повторять снайпера T или V (live_variant): в тот же момент и по той же цене — настоящей заявкой FAK
(купить, что есть не дороже лимита, остаток отменить).

🛡 Защита: цена монеты (Binance, иначе Chainlink) за guard_window секунд прошла
≥ guard_atr × ATR(1m) — снимаем все заявки по монете на guard_cooldown секунд.

Итог окна: исход по Chainlink (Up, если цена в конце не ниже страйка), потом сверка с
официальным исходом (Gamma). Выигравшая акция — $1, проигравшая — 0. Маркаут: середина цены
нашей стороны через 5 и 30 секунд после исполнения минус наша цена — минус значит, что после
наших покупок цена падала (нас «обстреливают»).
"""
from __future__ import annotations
import asyncio
import logging
import math
import random
import time
from dataclasses import dataclass, field

from config import settings
from src import atr_feed, binance_ws, book_stream, chainlink_feed, market_discovery, runtime_state as rt, speed, storage

log = logging.getLogger("maker")

DUR = {"5m": 300, "15m": 900}
SIDES = ("Up", "Down")
VARIANTS = {
    "A": dict(name="лучшая цена покупки, обе стороны", offset=0, improve=True, sides="both"),
    "G": dict(name="как A, но быстрый ⚡", offset=0, improve=True, sides="both", fast=True),
    "I": dict(name="как G ⚡, но не ставим, когда продавцов на лучшей цене заметно больше", offset=0, improve=True,
              sides="both", fast=True, imb=True),
    "J": dict(name="как I, но ⚡ в 3 раза чувствительнее", offset=0, improve=True, sides="both", fast=True, imb=True,
              fast_scale=1 / 3),
    "K": dict(name="как I, но ставим, только когда покупателей на лучшей цене явно больше (≥70%)", offset=0,
              improve=True, sides="both", fast=True, imb=True, imb_min=0.70),
    "L": dict(name="как J, но ставим, только когда покупателей на лучшей цене явно больше (≥70%)", offset=0,
              improve=True, sides="both", fast=True, imb=True, fast_scale=1 / 3, imb_min=0.70),
    "M": dict(name="как J, но не перебивает цену на тик — встаёт в очередь на лучшей покупке", offset=0,
              improve=False, sides="both", fast=True, imb=True, fast_scale=1 / 3),
    "N": dict(name="как J, но на тик ниже лучшей покупки", offset=-1, improve=False, sides="both", fast=True, imb=True,
              fast_scale=1 / 3),
    "P": dict(name="как J, но после рывка не ставит 10 с (а не 2 с)", offset=0, improve=True, sides="both", fast=True,
              imb=True, fast_scale=1 / 3, fast_cool=10.0),
    "S": dict(name="тень реала: правило реального варианта, его лимиты и настоящие задержки биржи", shadow=True),
    # 🔫 v6.9 — снайперы (тейкеры): не стоят в стакане, а покупают по чужой старой цене на рывке Binance
    "T": dict(name="🔫 снайпер: рывок Binance ≥0.15 ATR — покупает выигрывающую сторону по старой цене продажи "
                   "(тейкер, комиссия в цене), с нашей настоящей задержкой и удержанием биржи", taker=True,
              snipe_k=0.15, snipe_lat="taker", snipe_slip=0),
    "U": dict(name="🔫 как T, но наша часть задержки 0.05 с — если бы мы были самыми быстрыми (верхняя граница)",
              taker=True, snipe_k=0.15, snipe_lat=0.05, snipe_slip=0),
    "V": dict(name="🔫 как T, но доплачивает до 2 тиков сверх старой цены", taker=True, snipe_k=0.15,
              snipe_lat="taker", snipe_slip=2),
    "F": dict(name="фаворит от 0.60", offset=0, improve=True, sides="fav", min_price=0.60),
    "H": dict(name="как F, но быстрый ⚡", offset=0, improve=True, sides="fav", min_price=0.60, fast=True),
    "C": dict(name="только фаворит", offset=0, improve=True, sides="fav"),
    "E": dict(name="фаворит во второй части окна", offset=0, improve=True, sides="fav", min_elapsed=0.4),
    "B": dict(name="на тик ниже лучшей", offset=-1, improve=False, sides="both"),
    "D": dict(name="только аутсайдер", offset=0, improve=True, sides="dog"),
}
# Первый тест (ночь на 06.12, без паузы после исполнения) — в статистике отдельно
OLD_VARIANTS = {"A1": "A первого теста", "B1": "B первого теста", "C1": "C первого теста", "D1": "D первого теста"}
EPS = 1e-9
MIN_ORDER = 5.0                 # минимум биржи — 5 акций
PREFETCH_SEC = 75               # рынок следующего окна ищем заранее
DISCOVERY_RETRY_SEC = 5.0
UNSUB_AFTER_END_SEC = 20        # токены окна отписываем через столько после конца
SETTLE_WAIT_SEC = 3             # итог по Chainlink — не раньше, чем через столько после конца
GAMMA_AFTER_SEC = 180           # нет цены Chainlink на конец — берём официальный исход через столько
STALE_BOOK_SEC = 90             # стакан без обновлений дольше — не котируем
MARKOUTS = (5, 30)


def variant_text(v: str) -> str:
    if v == "R":
        return f"R — 💰 реальные деньги (вариант {rt.get('live_variant')})"
    if v in VARIANTS and is_shadow(v):
        return f"{v} — тень реала: правило {live_variant()}, лимиты и рынки реала"
    if v in VARIANTS:
        return f"{v} — {VARIANTS[v]['name']}"
    return f"{v} — {OLD_VARIANTS.get(v, 'старый вариант')} (без паузы после исполнения)"


@dataclass
class Order:
    variant: str
    side: str
    price: float
    size: float                 # сколько акций ещё не исполнено
    queue: float                # акций перед нами на нашей цене
    placed: float
    active_at: float
    cancel_at: float | None = None      # снятие отправлено: до этого момента заявку ещё могут исполнить


def is_shadow(v: str) -> bool:
    return bool(VARIANTS.get(v, {}).get("shadow"))


def is_taker(v: str) -> bool:
    """🔫 Снайпер (T, U, V): покупает по чужой цене на рывке, заявок в стакане не держит."""
    return bool(VARIANTS.get(v, {}).get("taker"))


def live_variant() -> str:
    """Правило, которое повторяет реал (и его тень S)."""
    v = rt.get("live_variant")
    return v if v in VARIANTS and not is_shadow(v) and not is_taker(v) else "J"


def spec(v: str) -> dict:
    """Правило варианта; у тени реала S — правило реального варианта."""
    s = VARIANTS[v]
    if s.get("shadow"):
        return {**VARIANTS[live_variant()], "name": s["name"], "shadow": True}
    return s


def is_fast(v: str) -> bool:
    return v in VARIANTS and bool(spec(v).get("fast"))


def live_markets() -> set:
    return {tuple(m.split(":", 1)) for m in rt.get("live_markets")}


def _alive(o: Order | None, now: float) -> bool:
    return o is not None and o.active_at <= now and (o.cancel_at is None or now < o.cancel_at)


def _keys():
    return [(v, s) for v in VARIANTS for s in SIDES]


@dataclass
class Win:
    asset: str
    tf: str
    start: int
    end: int
    slug: str
    tokens: dict
    strike: float | None = None
    orders: dict = field(default_factory=lambda: {k: None for k in _keys()})
    pos: dict = field(default_factory=lambda: {k: [0.0, 0.0] for k in _keys()})     # [акций, $]
    last_move: dict = field(default_factory=lambda: {k: 0.0 for k in _keys()})
    last_fill: dict = field(default_factory=lambda: {k: 0.0 for k in _keys()})
    quotes: int = 0
    moves: int = 0
    guards: int = 0
    fills: int = 0
    path: list = field(default_factory=list)
    last_path: float = 0.0
    done: bool = False          # отписались, ждём итога
    dying: list = field(default_factory=list)                                       # снимаются (ещё живы)
    fast_until: dict = field(default_factory=dict)          # ⚡ (вариант, сторона) → под угрозой до
    fast_base: dict = field(default_factory=lambda: {s: 0.0 for s in SIDES})        # для счёта рывков (базовый порог)
    fast_guards: int = 0
    taker_delay: float | None = None    # 🔫 удержание тейкера на этом рынке, с (поле рынка takerDelayMs)

    @property
    def key(self) -> tuple:
        return (self.asset, self.tf, self.start)

    def cost(self, v: str) -> float:
        return self.pos[(v, "Up")][1] + self.pos[(v, "Down")][1]


_wins: dict[tuple, Win] = {}
_token_map: dict[str, tuple] = {}           # токен -> (ключ окна, сторона)
_discovery: dict[tuple, float] = {}         # ключ -> когда можно искать снова
_pending: set = set()
_guard_until: dict[str, float] = {}
_seen_trades: dict[tuple, float] = {}
_markouts: list = []                        # (когда, id исполнения, ключ окна, сторона, цена, через сколько)
_snipes: list = []                          # 🔫 выстрелы снайперов, которые ещё «летят» до биржи
snipe_stats: dict = {}                      # вариант → {"try", "hit", "miss"} с запуска
SNIPE_COOL_SEC = 2.0            # после выстрела по стороне окна — пауза (один рывок — один выстрел)
SNIPE_MIN_LEFT = 5.0            # в последние секунды окна не стреляем
SNIPE_MIN_SHARES = 1.0          # досталось меньше — считаем промахом (крошки)
_tasks: set = set()
threat_hooks: list = []         # fn(окно, сторона, время, варианты) — ⚡ рывок Binance против стороны (реал)
snipe_hooks: list = []          # fn(окно, вариант, сторона, токен, лимит, цена продажи, рывок, время) — 🔫 выстрел
correction_hooks: list = []     # fn(строка окна, официальный исход, итоги было {вариант: $}, стало) — исправление
jump_hooks: list = []           # fn(монета, ход $, время) — начало рывка Binance (≥ 0.15 ATR за 1 с)
# v7.1: итог окна — по средним Chainlink (правило Polymarket с 07.08.2026): конец окна против конца прошлого
TWAP_SEC = {"5m": 30.0, "15m": 60.0}
# Задержки биржи для тени реала S (от решения до ответа биржи): по умолчанию из настроек, потом — намеренные реалом
shadow_lat = {"place": float(settings.SHADOW_PLACE_LAT), "cancel": float(settings.SHADOW_CANCEL_LAT)}
# последние задержки реала (очередь из live): тень S берёт случайную из них — с настоящим разбросом и хвостами
# (у реала 4% постановок и снятий дольше секунды), а не медиану
shadow_samples: dict = {"place": None, "cancel": None, "cancel_move": None, "cancel_jump": None, "taker": None}
# Задержки биржи по умолчанию — замер реала 07.12 (40 квантилей): постановка; снятие обычное («условия кончились»);
# перестановка; снятие на рывке (⚡ / 🛡 — на бирже в этот момент толчея: медиана 0.38 с против 0.14 с).
# v6.8: тест берёт их у ВСЕХ вариантов (PAPER_REAL_LAT) — до этого бумага считала снятие на рывке за 0.15–0.2 с,
# «успевала уйти» и не видела снайперов (на больших рывках у J/S/I/K — 0 покупок, у реала — 21 за 90 мин).
DEFAULT_LAT: dict = {"place": [0.08, 0.08, 0.08, 0.08, 0.08, 0.09, 0.09, 0.09, 0.1, 0.1, 0.11, 0.11, 0.12, 0.12, 0.13, 0.14, 0.15, 0.16, 0.17, 0.18, 0.19, 0.2, 0.21, 0.21, 0.22, 0.23, 0.24, 0.25, 0.26, 0.28, 0.3, 0.32, 0.35, 0.38, 0.44, 0.5, 0.62, 0.77, 0.95, 1.51], "cancel": [0.07, 0.07, 0.07, 0.07, 0.07, 0.08, 0.08, 0.08, 0.09, 0.09, 0.1, 0.1, 0.11, 0.11, 0.11, 0.12, 0.12, 0.13, 0.13, 0.13, 0.14, 0.14, 0.15, 0.16, 0.17, 0.18, 0.19, 0.2, 0.21, 0.22, 0.23, 0.25, 0.27, 0.29, 0.32, 0.37, 0.46, 0.54, 0.72, 1.11], "cancel_move": [0.08, 0.11, 0.12, 0.14, 0.15, 0.17, 0.17, 0.18, 0.19, 0.2, 0.21, 0.21, 0.22, 0.23, 0.24, 0.25, 0.25, 0.27, 0.28, 0.29, 0.32, 0.33, 0.36, 0.37, 0.39, 0.42, 0.46, 0.5, 0.54, 0.56, 0.59, 0.61, 0.68, 0.72, 0.81, 0.91, 1.07, 1.19, 1.63, 1.9], "cancel_jump": [0.07, 0.07, 0.08, 0.08, 0.1, 0.11, 0.13, 0.14, 0.14, 0.17, 0.18, 0.19, 0.21, 0.23, 0.26, 0.28, 0.3, 0.34, 0.36, 0.37, 0.39, 0.43, 0.46, 0.5, 0.59, 0.61, 0.67, 0.67, 0.69, 0.8, 0.86, 0.89, 0.96, 1.02, 1.18, 1.29, 1.35, 1.82, 2.28, 2.61]}
# taker (v7.0) — выстрел снайпера реала: от решения до ответа биржи, уже вместе с её удержанием тейкера
LAT_KINDS = tuple(DEFAULT_LAT) + ("taker",)
counters = {"trades": 0, "fills": 0, "since": time.time()}


def _now() -> float:
    return time.time()


def reset() -> None:
    """Для тестов (заявки и окна; быстрые снятия — в окнах)."""
    _wins.clear(); _token_map.clear(); _discovery.clear(); _pending.clear()
    _guard_until.clear(); _seen_trades.clear(); _markouts.clear(); _snipes.clear(); snipe_stats.clear()
    counters.update(trades=0, fills=0, since=_now())
    shadow_lat.update(place=float(settings.SHADOW_PLACE_LAT), cancel=float(settings.SHADOW_CANCEL_LAT))
    shadow_samples.update(place=None, cancel=None, cancel_move=None, cancel_jump=None, taker=None)


def delay(kind: str) -> float:
    """Задержка биржи: случайная из последних замеров реала (≥ 20), иначе — из замера 07.12 (DEFAULT_LAT)."""
    q = shadow_samples.get(kind)
    if q is not None and len(q) >= 20:
        return float(q[random.randrange(len(q))])
    d = DEFAULT_LAT.get(kind) or DEFAULT_LAT["cancel"]
    return float(d[random.randrange(len(d))])


def shadow_delay(kind: str) -> float:
    """Задержка тени S (то же, что у всех вариантов с v6.8)."""
    return delay(kind)


def real_lat() -> bool:
    return bool(settings.PAPER_REAL_LAT)


def window_start(tf: str, now: float) -> int:
    d = DUR[tf]
    return int(now // d) * d


def slug_of(asset: str, tf: str, start: int) -> str:
    return f"{asset}-updown-{tf}-{start}"


def enabled_markets() -> list[tuple[str, str]]:
    if not rt.get("on"):
        return []
    return [(a, tf) for a in rt.get("coins") for tf in rt.get("tfs") if tf in DUR]


def discovery_markets() -> list[tuple[str, str]]:
    """Где искать окна: рынки теста и, если включены реальные заявки, их рынки (даже если тест там выключен)."""
    out = list(enabled_markets())
    if rt.get("live_on"):
        for m in rt.get("live_markets"):
            a, tf = m.split(":", 1)
            if (a, tf) not in out and tf in DUR:
                out.append((a, tf))
    return out


def enabled_variants() -> list[str]:
    return [v for v in VARIANTS if v in rt.get("variants")]


# ------------------------------------------------------------------ окна ----

def add_window(asset: str, tf: str, start: int, up_token: str, down_token: str) -> Win:
    """Окно найдено: подписываемся на стакан, поднимаем уже купленное (после перезапуска)."""
    w = Win(asset=asset, tf=tf, start=int(start), end=int(start) + DUR[tf], slug=slug_of(asset, tf, start),
            tokens={"Up": up_token, "Down": down_token})
    td = market_discovery.taker_delay_ms.get(w.slug)
    w.taker_delay = None if td is None else td / 1000.0
    _wins[w.key] = w
    _token_map[up_token] = (w.key, "Up")
    _token_map[down_token] = (w.key, "Down")
    book_stream.subscribe([up_token, down_token], watch_after_ms=int(start) * 1000)
    storage.window_upsert(asset, tf, start, end_ts=w.end, slug=w.slug)
    for f in storage.fills_for_window(asset, tf, start):
        k = (f["variant"] or "A", f["side"])
        if k in w.pos:
            w.pos[k][0] += f["shares"] or 0.0
            w.pos[k][1] += f["usd"] or 0.0
            w.last_fill[k] = max(w.last_fill[k], f["ts"] or 0.0)
        w.fills += 1
    return w


async def _discover(asset: str, tf: str, start: int) -> None:
    key = (asset, tf, start)
    try:
        toks = await market_discovery.get_window_tokens(asset, tf, start)
        if toks and key not in _wins:
            add_window(asset, tf, start, toks[0], toks[1])
        elif not toks:
            _discovery[key] = _now() + DISCOVERY_RETRY_SEC
    except Exception as exc:  # noqa: BLE001
        log.debug("Рынок %s не найден: %s", slug_of(asset, tf, start), exc)
        _discovery[key] = _now() + DISCOVERY_RETRY_SEC
    finally:
        _pending.discard(key)


def ensure_windows(now: float) -> None:
    for asset, tf in discovery_markets():
        cur = window_start(tf, now)
        starts = [cur]
        if cur + DUR[tf] - now <= PREFETCH_SEC:
            starts.append(cur + DUR[tf])
        for st in starts:
            key = (asset, tf, st)
            if key in _wins or key in _pending or _discovery.get(key, 0) > now:
                continue
            _pending.add(key)
            try:
                t = asyncio.get_running_loop().create_task(_discover(asset, tf, st))
                _tasks.add(t)
                t.add_done_callback(_tasks.discard)
            except RuntimeError:            # нет цикла (тесты) — пропускаем
                _pending.discard(key)


# ---------------------------------------------------------------- котировка ----

def t_left(w: Win, now: float) -> float:
    return w.end - now


def in_zone(w: Win, now: float) -> bool:
    a, b = rt.window(w.tf)
    left = t_left(w, now)
    return now >= w.start and b <= left <= a


def guarded(asset: str, now: float) -> bool:
    return _guard_until.get(asset, 0.0) > now


def book_ok(token: str, now: float) -> bool:
    return not book_problem(token, now)               # нет / устарел / кривой (покупка ≥ продажи) — не котируем


def book_problem(token: str, now: float) -> str:
    """Почему по стакану токена котировать нельзя ("" — можно)."""
    b = book_stream.get_book(token)
    if not b or not b.get("bids") or not b.get("asks"):
        return "нет стакана"
    if now * 1000 - (b.get("received_ms") or 0) > STALE_BOOK_SEC * 1000:
        return "стакан устарел"
    if max(b["bids"]) >= min(b["asks"]) - EPS:
        return "стакан кривой"
    return ""


def quote(w: Win, side: str, now: float, variant: str = "A", mine: tuple | None = None) -> tuple[float | None, str]:
    """(цена, по которой вариант хочет стоять на этой стороне, "") или (None, почему не котировать).
    mine — наши реальные заявки в стакане этого токена: ({цена: акций} покупок, {цена: акций} продаж — это
    зеркало наших заявок на другой стороне). Реал решает по стакану БЕЗ себя — так же, как тест (бумажных
    заявок в стакане нет). До v6.5 реал видел себя: заявка, перебившая цену на тик, одна стоит на лучшей
    покупке → «покупателей нет» → реал тут же снимал её и через полсекунды ставил снова."""
    token = w.tokens[side]
    bad = book_problem(token, now)
    if bad:
        return None, bad
    mb, ma = mine or (None, None)
    bid, _bsz, ask, _asz = book_stream.top_of_book(token, mb, ma)
    if bid is None or ask is None:
        return None, "в стакане только мы"
    tick = book_stream.tick_size(token) or 0.01
    spec = globals()["spec"](variant)
    mid = (bid + ask) / 2
    if (spec["sides"] == "fav" and mid < 0.5 - EPS) or (spec["sides"] == "dog" and mid >= 0.5 - EPS):
        return None, "не та сторона (фаворит/аутсайдер)"
    if spec.get("min_elapsed") and (now - w.start) < spec["min_elapsed"] * DUR[w.tf]:
        return None, "рано в окне"
    if spec.get("imb"):
        im, th = imbalance(token, mine), imb_min(variant)
        if im < th - EPS:
            return None, f"покупателей мало: {im * 100:.0f}% < {th * 100:.0f}%"
    price = bid + spec["offset"] * tick
    if spec["improve"] and rt.get("improve") and ask - bid >= 2 * tick - EPS:
        price = bid + tick
    price = round(round(price / tick) * tick, 6)
    if ma:
        # своя заявка другой стороны в нашем стакане — продажа: купить по её цене — купить у себя (биржа отклонит
        # «только мейкер»). Тест при спреде 2 тика ставит обе стороны на середину, реал — одну на середину,
        # вторую на лучшую покупку.
        own_ask = min(ma)
        if price >= own_ask - EPS:
            price = round(round((own_ask - tick) / tick) * tick, 6)
            if price < bid - EPS:
                return None, "купили бы у себя"
    if price >= ask - EPS:                      # только мейкер: не пересекаем продажу
        return None, "пересекла бы продажу"
    lo = max(rt.get("min_price"), spec.get("min_price") or 0.0)
    if not (lo - EPS <= price <= rt.get("max_price") + EPS):
        return None, f"цена {price:.2f} вне {lo:.2f}–{rt.get('max_price'):.2f}"
    return price, ""


def desired_price(w: Win, side: str, now: float, variant: str = "A", mine: tuple | None = None) -> float | None:
    """Цена, по которой вариант хочет стоять на этой стороне, или None — не котировать (см. quote)."""
    return quote(w, side, now, variant, mine)[0]


def imbalance(token: str, mine: tuple | None = None) -> float:
    """Перекос очереди своей стороны: объём лучшей покупки / (покупки + продажи). Нет данных — 0.5.
    mine — наши реальные заявки ({покупки}, {продажи}): их не считаем, смотрим на чужие очереди."""
    mb, ma = mine or (None, None)
    _b, bsz, _a, asz = book_stream.top_of_book(token, mb, ma)
    bsz = bsz or 0.0
    tot = bsz + (asz or 0.0)
    return bsz / tot if tot > 0 else 0.5


def imb_min(v: str) -> float:
    """Порог доли покупателей варианта: свой (K) или общий из настроек (I, J)."""
    th = spec(v).get("imb_min")
    return float(rt.get("imb_min")) if th is None else float(th)


def fast_k(v: str) -> float:
    """Порог ⚡ варианта в ATR: общий из настроек × множитель варианта (J — в 3 раза чувствительнее)."""
    return float(rt.get("fast_atr")) * float(spec(v).get("fast_scale", 1.0))


def order_size(w: Win, side: str, variant: str = "A", price: float | None = None) -> float:
    """Сколько акций ставить с учётом лимитов окна варианта. Меньше минимума биржи — 0.
    Тень реала S — с лимитами реала и тем же расчётом, что у реальных заявок."""
    if is_shadow(variant):
        size = min(float(rt.get("live_size")), float(rt.get("live_max_shares")) - w.pos[(variant, side)][0])
        room = float(rt.get("live_max_usd")) - w.cost(variant)
        if price:
            size = min(size, math.floor(room / price + 1e-9))
        size = float(math.floor(size + 1e-9))
        return size if size >= MIN_ORDER - EPS else 0.0
    if is_taker(variant):
        # 🔫 у снайпера свой лимит окна (SNIPE_MAX_USD на обе стороны): больших рывков ~6 в минуту, и с лимитом
        # мейкера ($30) он стрелял бы только в первые минуты окна — а самое интересное как раз ближе к концу
        if w.cost(variant) >= float(settings.SNIPE_MAX_USD) - EPS:
            return 0.0
        return float(rt.get("size"))
    size = float(rt.get("size"))
    size = min(size, float(rt.get("max_shares")) - w.pos[(variant, side)][0])
    if w.cost(variant) >= float(rt.get("max_usd")) - EPS:
        return 0.0
    return size if size >= MIN_ORDER - EPS else 0.0


def _log_order(w: Win, o: Order, action: str, note: str = "", now: float | None = None) -> None:
    """В журнал — только снятия защитой: обычных постановок и перестановок тысячи в час (их считаем в окне)."""
    if action == "cancel" and note.startswith("🛡"):
        storage.order_event(now or _now(), o.variant, w.asset, w.tf, w.start, o.side, action, o.price, o.size,
                            o.queue, note)


def cancel(w: Win, key: tuple, note: str, now: float | None = None, kind: str = "cancel") -> None:
    """Снять заявку. Снятие доходит до биржи не сразу — до этого заявку ещё могут исполнить (как в жизни).
    kind — какая задержка: cancel (обычное), cancel_move (перестановка), cancel_jump (на рывке: ⚡ / 🛡).
    v6.8 (PAPER_REAL_LAT): у всех вариантов — настоящие задержки реала; иначе — как раньше (MAKER_CANCEL_LATENCY_SEC
    у ⚡ вариантов, у медленных A/F — сразу)."""
    o = w.orders.get(key)
    if o is None:
        return
    _log_order(w, o, "cancel", note, now)
    w.orders[key] = None
    sh = is_shadow(o.variant)
    now = _now() if now is None else now
    if real_lat():
        lat = delay(kind)
        dies = True
    else:
        lat = shadow_delay("cancel") if sh else float(settings.MAKER_CANCEL_LATENCY_SEC)
        dies = is_fast(o.variant) or sh
    if dies and lat > 0 and o.active_at <= now:
        o.cancel_at = now + lat
        w.dying.append(o)


def cancel_window(w: Win, note: str, now: float | None = None, kind: str = "cancel") -> None:
    for k in _keys():
        cancel(w, k, note, now, kind)


def cancel_all(asset: str | None = None, note: str = "") -> None:
    for w in list(_wins.values()):
        if asset is None or w.asset == asset:
            cancel_window(w, note)


def place(w: Win, key: tuple, price: float, size: float, now: float, moved: bool) -> Order:
    v, side = key
    queue = book_stream.level_size(w.tokens[side], "bid", price)     # встаём в конец очереди на этой цене
    lat = delay("place") if (real_lat() or is_shadow(v)) else settings.MAKER_LATENCY_SEC
    o = Order(variant=v, side=side, price=price, size=size, queue=queue, placed=now, active_at=now + float(lat))
    w.orders[key] = o
    w.last_move[key] = now
    if moved:
        w.moves += 1
    else:
        w.quotes += 1
    _log_order(w, o, "move" if moved else "place", now=now)
    return o


def manage(w: Win, now: float) -> None:
    """Поставить / переставить / снять заявки окна (по всем вариантам)."""
    active = (w.asset, w.tf) in enabled_markets() and in_zone(w, now) and not guarded(w.asset, now)
    on_vars = enabled_variants()
    lm = live_markets()
    for key in _keys():
        v, side = key
        if is_taker(v):                 # 🔫 снайперы заявок в стакане не держат
            continue
        o = w.orders.get(key)
        if not active or v not in on_vars or (is_shadow(v) and (w.asset, w.tf) not in lm):
            if o is not None:
                cancel(w, key, "окно котирования закончилось" if active is False and now >= w.start else "выключено",
                       now)
            continue
        price = desired_price(w, side, now, v)
        size = order_size(w, side, v, price) if price is not None else 0.0
        if price is None or size <= 0:
            if o is not None:
                cancel(w, key, "нет цены или лимит", now)
            continue
        if is_fast(v) and w.fast_until.get(key, 0.0) > now:   # ⚡ Binance рванул против этой стороны
            if o is not None:
                cancel(w, key, "⚡ рывок против стороны", now)
            continue
        if is_shadow(v):
            requote = float(settings.LIVE_FAST_REQUOTE_SEC if is_fast(v) else settings.LIVE_REQUOTE_SEC)
        else:
            requote = float(settings.FAST_REQUOTE_SEC if is_fast(v) else settings.MAKER_REQUOTE_SEC)
        if o is None:
            if now - w.last_fill[key] < rt.cooldown(w.tf):      # пауза после исполнения на этой стороне
                continue
            place(w, key, price, size, now, moved=False)
        elif abs(o.price - price) > EPS and now - w.last_move[key] >= requote:
            cancel(w, key, "переставляю", now, "cancel_move")
            place(w, key, price, size, now, moved=True)
        elif o.active_at <= now:
            # очередь перед нами не может быть больше, чем стоит на уровне (отмены считаем позади нас)
            lvl = book_stream.level_size(w.tokens[side], "bid", o.price)
            if lvl < o.queue:
                o.queue = lvl


def _context(w: Win, side: str, now: float) -> dict:
    other = "Down" if side == "Up" else "Up"
    bid, _a, ask, _b = book_stream.top_of_book(w.tokens[side])
    obid, _c, oask, _d = book_stream.top_of_book(w.tokens[other])
    cl, _age = chainlink_feed.latest(w.asset)
    bn, _bage = binance_ws.latest(w.asset)
    sg = 1.0 if side == "Up" else -1.0
    mv1, mv3 = binance_ws.change(w.asset, 1.0, now), binance_ws.change(w.asset, 3.0, now)
    return dict(bid=bid, ask=ask, opp_bid=obid, opp_ask=oask, cl_price=cl, strike=w.strike,
                atr=atr_feed.get(w.asset, now), bn_price=bn, imb=round(imbalance(w.tokens[side]), 4),
                bn_mv1=None if mv1 is None else round(mv1 * sg, 6), bn_mv3=None if mv3 is None else round(mv3 * sg, 6))


def fill(w: Win, key: tuple, shares: float, how: str, now: float, queue_before: float | None = None) -> float:
    """Исполнить текущую заявку (вариант, сторона) на shares акций (не больше остатка)."""
    return fill_order(w, w.orders.get(key), shares, how, now, queue_before)


def fill_order(w: Win, o: Order | None, shares: float, how: str, now: float,
               queue_before: float | None = None) -> float:
    """Исполнить заявку (текущую или уже снимаемую) на shares акций. Возвращает исполненное."""
    if o is None or shares <= EPS:
        return 0.0
    key = (o.variant, o.side)
    q = math.floor(min(o.size, shares) * 10000 + 1e-6) / 10000
    if q <= EPS:
        return 0.0
    o.size -= q
    w.last_fill[key] = now
    usd = round(q * o.price, 6)
    w.pos[key][0] += q
    w.pos[key][1] += usd
    w.fills += 1
    counters["fills"] += 1
    fid = storage.fill_insert(ts=now, variant=o.variant, asset=w.asset, tf=w.tf, start_ts=w.start, side=o.side,
                              price=o.price, shares=q, usd=usd, t_left=round(t_left(w, now), 1), how=how,
                              queue_before=queue_before, **_context(w, o.side, now))
    for dt in MARKOUTS:
        _markouts.append((now + dt, fid, w.key, o.side, o.price, dt))
    if o.size <= EPS:
        if w.orders.get(key) is o:
            w.orders[key] = None
        elif o in w.dying:
            w.dying.remove(o)
    return q


def on_trade(asset_id: str, price: float, size: float, side: str, server_ms, recv_ms) -> None:
    """Сделка на рынке: исполнила бы она заявки вариантов? Каждый вариант — отдельно и независимо."""
    m = _token_map.get(asset_id)
    if not m:
        return
    w = _wins.get(m[0])
    if w is None:
        return
    now = _now()
    counters["trades"] += 1
    p_up = price if m[1] == "Up" else 1.0 - price
    stamp = server_ms if server_ms else (recv_ms // 200 if recv_ms else int(now * 5))
    dk = (w.key, round(p_up, 4), round(size, 4), stamp)
    if dk in _seen_trades:                          # одна и та же сделка пришла и по Up, и по Down
        return
    _seen_trades[dk] = now
    for v in VARIANTS:
        cand = []
        orders = [w.orders.get((v, s)) for s in SIDES] + [o for o in w.dying if o.variant == v]
        for i, o in enumerate(orders):
            if not _alive(o, now):
                continue
            p_side = p_up if o.side == "Up" else 1.0 - p_up
            if p_side < o.price - EPS:
                cand.append((0, i, o, "насквозь"))
            elif abs(p_side - o.price) <= EPS:
                cand.append((1, i, o, "очередь"))
        left = size
        for _rank, _i, o, how in sorted(cand, key=lambda c: (c[0], c[1])):
            if left <= EPS:
                break
            if how == "насквозь":
                got = fill_order(w, o, left, how, now, queue_before=o.queue)
            else:
                before = o.queue
                take = max(0.0, left - o.queue)
                o.queue = max(0.0, o.queue - left)
                got = fill_order(w, o, take, how, now, queue_before=before) if take > EPS else 0.0
                left -= min(left, before)
            left -= got


def check_cross(w: Win, now: float) -> None:
    """Продавец встал по нашей цене или дешевле — в жизни он продал бы нам (только если включено cross_fill)."""
    if not rt.get("cross_fill"):
        return
    for o in [w.orders.get(k) for k in _keys()] + list(w.dying):
        if not _alive(o, now):
            continue
        token = w.tokens[o.side]
        b = book_stream.get_book(token)
        if not b or not b.get("asks") or not b.get("bids"):
            continue
        if max(b["bids"]) >= min(b["asks"]) - EPS:      # кривой стакан — не верим
            continue
        avail = book_stream.ask_size_upto(token, o.price)
        if avail > EPS:
            fill_order(w, o, avail, "продавец в стакане", now, queue_before=o.queue)


# ------------------------------------------------------------------ защита ----

def _move_chainlink(asset: str, window: float, now: float) -> float | None:
    p_now, age = chainlink_feed.latest(asset)
    if p_now is None or age is None or age > 5:
        return None
    p0 = chainlink_feed.price_at(asset, now - window, tolerance_sec=max(2.0, window))
    return abs(p_now - p0) if p0 is not None else None


def guard_check(now: float) -> None:
    k = float(rt.get("guard_atr"))
    if k <= 0:
        return
    window = float(rt.get("guard_window"))
    for asset in {a for a, _tf in discovery_markets()}:
        atr = atr_feed.get(asset, now)
        if not atr:
            continue
        mv, src = binance_ws.move(asset, window, now), "binance"
        if mv is None:
            mv, src = _move_chainlink(asset, window, now), "chainlink"
        if mv is None or mv < k * atr:
            continue
        was = guarded(asset, now)
        until = now + float(rt.get("guard_cooldown"))
        _guard_until[asset] = until
        if not was:
            storage.guard_event(now, asset, mv, atr, src, until)
            for w in _wins.values():
                if w.asset == asset and w.start <= now <= w.end:
                    w.guards += 1
                    cancel_window(w, f"🛡 рывок {mv:.4g} за {window:g}с (ATR {atr:.4g})", now, "cancel_jump")


# ---------------------------------------------------------------- 🔫 снайпер ----
# v6.9: «не можешь победить — присоединяйся». Реал терял деньги на рывках Binance: пока снятие его старой заявки
# шло до биржи (0.38 с медиана), её забирали снайперы. Они зарабатывают на том, что стакан Polymarket отстаёт от
# спота (медиана ≈0.5 с; в трети больших рывков он не сдвинулся и через 0.4 с). Бумажный снайпер проверяет, можем
# ли так же мы — с нашей настоящей задержкой (T, V) и с идеальной (U), с комиссией тейкера.

def fee_rate(asset: str) -> float:
    """Коэффициент комиссии тейкера (fee × p × (1 − p) на акцию): BTC 5m/15m Up/Down — 0.05 (с 21.11.2026),
    прочая крипта — 0.01. Мейкер не платит."""
    return float(settings.TAKER_FEE_BTC if asset == "btc" else settings.TAKER_FEE_OTHER)


def hold_sec(w: "Win | None") -> float:
    """Удержание тейкера биржей (с): у рынка — из его поля takerDelayMs, нет данных — TAKER_DELAY_SEC. Заявку,
    которая сразу исполнится, биржа держит это время и только потом сводит со стаканом (v7.0: в v6.9 бумага
    этого не знала и считала, что выстрел исполняется сразу по прилёте)."""
    if w is not None and w.taker_delay is not None:
        return float(w.taker_delay)
    return float(settings.TAKER_DELAY_SEC)


def snipe_lat(v: str, w: "Win | None" = None) -> float:
    """Через сколько после решения выстрел сведут со стаканом.
    U: 0.05 с + удержание биржи. T, V: случайная из настоящих выстрелов реала (≥ 20 — в них удержание уже есть),
    пока их нет — случайная из наших снятий на рывке + удержание."""
    lat = spec(v).get("snipe_lat", "taker")
    if isinstance(lat, (int, float)):
        return float(lat) + hold_sec(w)
    q = shadow_samples.get("taker")
    if q is not None and len(q) >= 20:
        return float(q[random.randrange(len(q))])
    return delay("cancel_jump") + hold_sec(w)


def snipers() -> list[str]:
    return [v for v in enabled_variants() if is_taker(v)]


def snipe_check(asset: str, chg: float, atr: float, now: float, on: list[str]) -> None:
    """Рывок Binance на chg (знак — направление): снайперы стреляют по выигрывающей стороне каждого окна монеты.
    Лимит — лучшая продажа в момент решения (+ snipe_slip тиков); что купим — решится, когда выстрел «долетит»."""
    hit = [v for v in on if abs(chg) >= float(spec(v).get("snipe_k", 0.15)) * atr]
    if not hit:
        return
    side = "Up" if chg > 0 else "Down"
    markets = enabled_markets()
    # v7.1: дешевле SNIPE_MIN_PRICE не стреляем — на бумаге такие покупки теряли 44–67%, а с минимумом $1
    # выстрел по 0.10 — это 10 акций
    lo, hi = max(float(rt.get("min_price")), float(settings.SNIPE_MIN_PRICE)), float(rt.get("max_price"))
    for w in list(_wins.values()):
        if w.asset != asset or (w.asset, w.tf) not in markets or now < w.start or t_left(w, now) < SNIPE_MIN_LEFT:
            continue
        token = w.tokens[side]
        if book_problem(token, now):
            continue
        _b, _bs, ask, _as = book_stream.top_of_book(token)
        if ask is None or not (lo - EPS <= ask <= hi + EPS):
            continue
        tick = book_stream.tick_size(token) or 0.01
        for v in hit:
            key = (v, side)
            if now - w.last_move[key] < SNIPE_COOL_SEC:
                continue
            limit = round(ask + int(spec(v).get("snipe_slip", 0)) * tick, 6)
            size = order_size(w, side, v, limit)
            if size <= 0:
                continue
            w.last_move[key] = now
            lat = snipe_lat(v, w)
            trig = round(abs(chg) / atr, 4)
            snipe_stats.setdefault(v, {"try": 0, "hit": 0, "miss": 0})["try"] += 1
            _snipes.append(dict(v=v, wkey=w.key, side=side, token=token, limit=limit, ask0=ask, size=size,
                                due=now + lat, lat=lat, trig=trig))
            for h in snipe_hooks:               # 💰 реал-снайпер стреляет в тот же момент, по той же цене
                try:
                    h(w, v, side, token, limit, ask, trig, now)
                except Exception as exc:  # noqa: BLE001
                    log.warning("🔫 реал: %s", exc)


def process_snipes(now: float) -> None:
    """Выстрелы, которые «долетели» до биржи: берём то, что к этому моменту лежит в стакане не дороже лимита."""
    if not _snipes:
        return
    due = [s for s in _snipes if s["due"] <= now]
    if not due:
        return
    _snipes[:] = [s for s in _snipes if s["due"] > now]
    for s in due:
        w = _wins.get(s["wkey"])
        if w is not None:
            _snipe_exec(w, s, now)


def _snipe_exec(w: Win, s: dict, now: float) -> None:
    v, side, token = s["v"], s["side"], s["token"]
    st = snipe_stats.setdefault(v, {"try": 0, "hit": 0, "miss": 0})
    bad = book_problem(token, now)
    b = book_stream.get_book(token)
    r = fee_rate(w.asset)
    got = cost = fee = 0.0
    if not bad:
        for p, q in sorted(b["asks"].items()):
            if p > s["limit"] + EPS or got >= s["size"] - EPS:
                break
            take = min(float(q), s["size"] - got)
            got += take
            cost += take * p
            fee += take * r * p * (1 - p)
    got = math.floor(got * 10000 + 1e-6) / 10000
    ask_now = min(b["asks"]) if b and b.get("asks") else None
    info = (f"рывок {s['trig']:.2f} ATR · задержка {s['lat']:.2f} с · было {s['ask0']:.2f} · стало "
            + (f"{ask_now:.2f}" if ask_now is not None else "—") + f" · осталось {t_left(w, now):.0f} с")
    if got < SNIPE_MIN_SHARES - EPS:
        st["miss"] += 1
        storage.order_event(now, v, w.asset, w.tf, w.start, side, "snipe", s["limit"], 0.0, round(s["lat"], 3),
                            f"мимо · {info}" + (f" · {bad}" if bad else ""))
        return
    st["hit"] += 1
    price = round((cost + fee) / got, 6)
    _taker_fill(w, v, side, got, price, now, trig=s["trig"], lat=round(s["lat"], 3), ask0=s["ask0"])
    storage.order_event(now, v, w.asset, w.tf, w.start, side, "snipe", s["limit"], got, round(s["lat"], 3),
                        f"взял · {info} · по {cost / got:.3f} + комиссия {fee / got * 100:.2f}¢")


def _taker_fill(w: Win, v: str, side: str, q: float, price: float, now: float, **extra) -> int:
    """Записать покупку снайпера (цена — уже с комиссией): позиция, исполнение, маркауты."""
    key = (v, side)
    usd = round(q * price, 6)
    w.last_fill[key] = now
    w.pos[key][0] += q
    w.pos[key][1] += usd
    w.fills += 1
    counters["fills"] += 1
    fid = storage.fill_insert(ts=now, variant=v, asset=w.asset, tf=w.tf, start_ts=w.start, side=side, price=price,
                              shares=q, usd=usd, t_left=round(t_left(w, now), 1), how="тейкер",
                              **_context(w, side, now), **extra)
    for dt in MARKOUTS:
        _markouts.append((now + dt, fid, w.key, side, price, dt))
    return fid


def hold_text() -> str:
    """Для 📶: какое удержание тейкера у рынков сейчас (из данных Polymarket) и что берёт бумага."""
    seen = {}
    for w in _wins.values():
        seen.setdefault((w.asset, w.tf), w.taker_delay)
    if not seen:
        return ""
    parts = [f"{a.upper()} {tf} " + (f"{d * 1000:.0f} мс" if d is not None else f"нет данных (считаю "
                                     f"{float(settings.TAKER_DELAY_SEC) * 1000:.0f} мс)")
             for (a, tf), d in sorted(seen.items())]
    q = shadow_samples.get("taker")
    src = (f"задержка выстрела — из {len(q)} настоящих выстрелов реала" if q is not None and len(q) >= 20 else
           "задержка выстрела — наши снятия на рывке + удержание (настоящих выстрелов реала пока < 20)")
    return "⏳ Удержание тейкера биржей: " + ", ".join(parts) + f". Бумажные снайперы: {src}."


def snipe_text() -> str:
    """Для 📶: сколько выстрелов снайперов попало с запуска бота."""
    on = snipers()
    if not on:
        return ""
    parts = []
    for v in on:
        st = snipe_stats.get(v) or {}
        n, h = st.get("try", 0), st.get("hit", 0)
        parts.append(f"{v} {h} из {n}" + (f" ({h * 100 / n:.0f}%)" if n else ""))
    return ("🔫 Снайперы — попаданий из выстрелов с запуска: " + ", ".join(parts)
            + ". Итог и маркаут (уже за вычетом комиссии) — в 📊.")


def on_binance(asset: str, price: float, ts: float) -> None:
    """⚡ Каждая сделка Binance: цена за fast_window секунд ушла на ≥ порог варианта × ATR — сторона, против
    которой ушла цена (рост — Down, падение — Up), у этого быстрого варианта снимается и fast_cool секунд не
    ставится. Порог: общий fast_atr (G, I, K), у J — в 3 раза меньше. 🔫 Снайперы на том же ходе стреляют по
    выигрывающей стороне (свой порог snipe_k)."""
    now = _now()
    process_snipes(now)                         # 🔫 выстрелы, которым пора «долететь» до биржи
    base = float(rt.get("fast_atr"))
    shooters = snipers()
    if base <= 0 and not shooters:
        return
    # ход считаем по часам Binance (время сделки) — расхождение часов сервера не ломает защиту
    chg = binance_ws.change(asset, float(rt.get("fast_window")), ts if ts and abs(ts - now) < 30 else now)
    if chg is None:
        return
    atr = atr_feed.get(asset, now)
    if not atr:
        return
    if abs(chg) >= speed.JUMP_K * atr and speed.mark_jump(now):     # 📶 замеры «на рывке» / «спокойно»
        for h in jump_hooks:                    # начало рывка — 🧪 пробная заявка (live)
            try:
                h(asset, chg, now)
            except Exception as exc:  # noqa: BLE001
                log.warning("рывок: %s", exc)
    if shooters:
        snipe_check(asset, chg, atr, now, shooters)
    if base <= 0:
        return
    hit = {v for v in VARIANTS if is_fast(v) and abs(chg) >= fast_k(v) * atr}
    if not hit:
        return
    side = "Down" if chg > 0 else "Up"
    until = now + float(rt.get("fast_cool"))
    base_hit = abs(chg) >= base * atr
    for w in list(_wins.values()):
        if w.asset != asset or not (w.start <= now <= w.end):
            continue
        if base_hit:
            if w.fast_base[side] <= now:
                w.fast_guards += 1
            w.fast_base[side] = max(w.fast_base[side], until)
        for v in hit:
            cool = spec(v).get("fast_cool")
            u = until if cool is None else now + float(cool)
            w.fast_until[(v, side)] = max(w.fast_until.get((v, side), 0.0), u)
            cancel(w, (v, side), "⚡ рывок против стороны", now, "cancel_jump")
        for hook in threat_hooks:
            try:
                hook(w, side, now, hit)
            except Exception as exc:  # noqa: BLE001
                log.debug("Крючок рывка: %s", exc)


# --------------------------------------------------------------- путь окна ----

def _num(x, nd=4):
    return None if x is None else round(float(x), nd)


def record_path(w: Win, now: float) -> None:
    if now - w.last_path < float(settings.REC_STEP_SEC) or not (w.start <= now <= w.end):
        return
    w.last_path = now
    ub, ubs, ua, uas = book_stream.top_of_book(w.tokens["Up"])
    db, _dbs, da, _das = book_stream.top_of_book(w.tokens["Down"])
    cl, _ = chainlink_feed.latest(w.asset)
    bn, _ = binance_ws.latest(w.asset)
    ou, od = w.orders.get(("A", "Up")), w.orders.get(("A", "Down"))
    w.path.append([round(t_left(w, now), 1), ub, ua, db, da, ubs, uas, _num(cl, 6), _num(bn, 6),
                   _num(atr_feed.get(w.asset, now), 6), ou.price if ou else None, od.price if od else None])
    if w.strike is None and now >= w.start + 1:
        w.strike = chainlink_feed.strike_for(w.slug, w.asset, w.start, TWAP_SEC.get(w.tf, 0.0), now)


# --------------------------------------------------------------------- итог ----

def _mid(w: Win, side: str) -> float | None:
    bid, _a, ask, _b = book_stream.top_of_book(w.tokens[side])
    if bid is None or ask is None:
        return None
    return (bid + ask) / 2


def process_markouts(now: float) -> None:
    keep = []
    for due, fid, key, side, price, dt in _markouts:
        if due > now:
            keep.append((due, fid, key, side, price, dt))
            continue
        w = _wins.get(key)
        mid = _mid(w, side) if w is not None and now <= w.end + 2 else None
        if mid is not None:
            storage.fill_update(fid, **{f"mark{dt}": round(mid - price, 4)})
    _markouts[:] = keep


def settle_window(asset: str, tf: str, start: int, outcome: str, cl_end: float | None, source: str) -> dict:
    """Итог окна по исходу: обновить исполнения и окно. Возвращает {вариант: P&L}."""
    by = {}
    fl = storage.fills_for_window(asset, tf, start)
    for f in fl:
        won = 1 if f["side"].lower() == outcome.lower() else 0
        p = round((f["shares"] if won else 0.0) - f["usd"], 6)
        storage.fill_update(f["id"], won=won, pnl=p)
        b = by.setdefault(f["variant"] or "A", {"sh_up": 0.0, "usd_up": 0.0, "sh_dn": 0.0, "usd_dn": 0.0, "pnl": 0.0})
        sfx = "up" if f["side"] == "Up" else "dn"
        b["sh_" + sfx] += f["shares"]
        b["usd_" + sfx] += f["usd"]
        b["pnl"] += p
    for b in by.values():
        for k in b:
            b[k] = round(b[k], 6)
    fields = dict(outcome=outcome, by_var=by, settled_ts=int(_now()), fills=len(fl))
    if cl_end is not None:
        fields["cl_end"] = cl_end
    if source == "gamma":
        fields["gamma_outcome"] = outcome
    storage.window_upsert(asset, tf, start, **fields)
    return {v: b["pnl"] for v, b in by.items()}


def _flush_window(w: Win) -> None:
    storage.window_upsert(w.asset, w.tf, w.start, strike=w.strike, quotes=w.quotes, moves=w.moves,
                          guards=w.guards, path=w.path or None, fast_guards=w.fast_guards)


def finish_windows(now: float) -> None:
    """После конца окна: снять заявки, отписаться, сохранить путь; итог — по Chainlink."""
    for key, w in list(_wins.items()):
        if now < w.end:
            continue
        cancel_window(w, "окно закончилось", now)
        if now >= w.end + 2:
            w.dying.clear()
        if not w.done and now >= w.end + UNSUB_AFTER_END_SEC:
            w.done = True
            if w.strike is None:
                w.strike = chainlink_feed.strike_for(w.slug, w.asset, w.start, TWAP_SEC.get(w.tf, 0.0), now)
            _flush_window(w)
            book_stream.unsubscribe(list(w.tokens.values()))
            for t in w.tokens.values():
                _token_map.pop(t, None)
        if w.done:
            _wins.pop(key, None)


async def settle_due(now: float) -> None:
    for row in storage.windows_unsettled(now - SETTLE_WAIT_SEC):
        asset, tf, start, end = row["asset"], row["tf"], row["start_ts"], row["end_ts"]
        if (asset, tf, start) in _wins and not _wins[(asset, tf, start)].done and now < end + UNSUB_AFTER_END_SEC:
            continue                                  # путь ещё пишется
        tw = TWAP_SEC.get(tf, 0.0)
        strike = row["strike"] or chainlink_feed.strike_for(row["slug"] or slug_of(asset, tf, start), asset, start,
                                                            tw, now)
        cl_end = chainlink_feed.twap(asset, end - tw, end) if tw else None
        if cl_end is None and now >= end + 30:              # среднего нет (дыра в данных) — по снимку
            cl_end = chainlink_feed.price_after(asset, end)
        if strike and cl_end:
            if row["strike"] is None:
                storage.window_upsert(asset, tf, start, strike=strike)
            settle_window(asset, tf, start, "Up" if cl_end >= strike else "Down", cl_end, "chainlink")
        elif now >= end + GAMMA_AFTER_SEC:
            try:
                res = await market_discovery.get_resolution(row["slug"] or slug_of(asset, tf, start))
            except Exception as exc:  # noqa: BLE001
                log.debug("Исход %s: %s", row["slug"], exc)
                res = None
            if res:
                settle_window(asset, tf, start, "Up" if res.upper() == "UP" else "Down", None, "gamma")
            elif now >= end + 6 * 3600:               # так и не узнали — закрываем без итога
                storage.window_upsert(asset, tf, start, settled_ts=int(now), outcome="?")


async def confirm_due(now: float) -> None:
    """Сверить итог по Chainlink с официальным исходом (Gamma); не совпал — пересчитать."""
    for row in storage.windows_to_confirm(now - 240, now - 6 * 3600):
        try:
            res = await market_discovery.get_resolution(row["slug"] or slug_of(row["asset"], row["tf"], row["start_ts"]))
        except Exception as exc:  # noqa: BLE001
            log.debug("Сверка %s: %s", row["slug"], exc)
            continue
        if not res:
            continue
        official = "Up" if res.upper() == "UP" else "Down"
        if official != row["outcome"]:
            log.warning("Исход %s: по Chainlink %s, официально %s — пересчитываю", row["slug"], row["outcome"], official)
            old: dict = {}
            for f in storage.fills_for_window(row["asset"], row["tf"], row["start_ts"]):
                old[f["variant"] or "A"] = old.get(f["variant"] or "A", 0.0) + (f["pnl"] or 0.0)
            new = settle_window(row["asset"], row["tf"], row["start_ts"], official, row["cl_end"], "gamma")
            for h in correction_hooks:                  # 💰 реал: сообщить, что итог окна поменялся
                try:
                    h(dict(row), official, old, new)
                except Exception as exc:  # noqa: BLE001
                    log.warning("исправление итога: %s", exc)
        else:
            storage.window_upsert(row["asset"], row["tf"], row["start_ts"], gamma_outcome=official)
        await asyncio.sleep(0.2)


# -------------------------------------------------------------------- цикл ----

def step(now: float) -> None:
    """Один проход: окна, защита, заявки, исполнения по стакану, путь, маркауты."""
    ensure_windows(now)
    process_snipes(now)
    guard_check(now)
    for w in list(_wins.values()):
        if now < w.start:
            continue
        if w.dying:
            w.dying[:] = [o for o in w.dying if o.cancel_at is not None and now < o.cancel_at and o.size > EPS]
        record_path(w, now)
        manage(w, now)
        check_cross(w, now)
    process_markouts(now)
    finish_windows(now)
    if len(_seen_trades) > 5000:
        edge = now - 30
        for k in [k for k, t in _seen_trades.items() if t < edge]:
            _seen_trades.pop(k, None)


async def run_forever() -> None:
    book_stream.add_trade_listener(on_trade)
    binance_ws.add_listener(on_binance)
    last_slow = 0.0
    while True:
        now = _now()
        try:
            step(now)
            if now - last_slow >= 15:
                last_slow = now
                await settle_due(now)
                await confirm_due(now)
        except Exception as exc:  # noqa: BLE001 — цикл не должен падать
            log.exception("Мейкер: ошибка цикла: %s", exc)
        await asyncio.sleep(float(settings.MAKER_LOOP_SEC))


# ------------------------------------------------------------------ сводка ----

def live_lines(now: float | None = None) -> list[str]:
    """Что происходит прямо сейчас — для главного экрана: заявки варианта A и купленное по вариантам."""
    now = _now() if now is None else now
    out = []
    for w in sorted(_wins.values(), key=lambda x: (x.asset, x.tf, x.start)):
        if not (w.start <= now <= w.end):
            continue
        left = int(w.end - now)
        parts = []
        for s in SIDES:
            o = w.orders.get(("A", s))
            parts.append(f"{s} " + (f"{o.price:.2f}" + (f" (очередь {o.queue:.0f})" if o.queue > 0 else "") if o else "—"))
        bought = ", ".join(f"{v} ${w.cost(v):.2f}" for v in enabled_variants() if w.cost(v) > 0)
        g = " 🛡" if guarded(w.asset, now) else ""
        out.append(f"{w.asset.upper()} {w.tf} ({left // 60}:{left % 60:02d}){g}: заявки A — " + ", ".join(parts)
                   + (f"; куплено {bought}" if bought else ""))
    return out
