"""
🔎 Сканер кошельков (v8.0): кто стабильно зарабатывает на крипто-рынках Up/Down Polymarket.

1. 🗺 Рынки. По кускам по 15 минут спрашиваем у Gamma, какие рынки закрылись, и оставляем крипто Up/Down
   нужных монет и таймфреймов: 5 мин, 15 мин, 4 часа (слаг btc-updown-5m-…), часовые
   (bitcoin-up-or-down-december-9-8am-et) и дневные (…-up-or-down-on-december-9). Идём от свежих к старым, пока
   не дойдём до SCAN_DAYS дней. Чего Gamma по дате конца не отдала — добираем по слагам. Кусок моложе часа
   досматриваем ещё раз (рынки закрываются не сразу), нерешённые рынки перепроверяем, через двое суток — пропуск.
2. 💱 Сделки. По решённым рынкам одной монеты и таймфрейма (пачкой до 20, размер пачки подбирается по тому, сколько
   в рынке сделок) забираем из Data API сделки тейкеров от SCAN_MIN_FILL_USD $ — страницами, не держа всё в памяти.
   Итог кошелька в рынке = деньги (продажи − покупки) − комиссия тейкера + акции выигравшего исхода. В базу —
   только суммы по кошельку, дню, таймфрейму и монете (сделок — миллионы).
3. 🏆 Оценка (раз в SCORE_EVERY_MIN мин): стратегия = кошелёк × таймфрейм за SCAN_DAYS дней; отбор — criteria_text().
4. 🔬 Паспорт (лучшим SCAN_PROFILE_TOP и всем ⭐, раз в PROFILE_EVERY_H ч, или по кнопке): все сделки кошелька за
   PROFILE_DAYS дней, и мейкерские → кто он, когда входит, по какой цене, на ведущую сторону или против, отрыв цены
   от страйка в % и ATR и ход Binance перед входом (минутные свечи), держит или продаёт, обе стороны, как меняет
   ставку после проигрыша. Из этого — «правило для повтора».
5. ⭐ Наблюдение: сделки выбранных кошельков раз в WATCH_POLL_SEC с — в базу с обстановкой; 🔔 — сообщение на
   каждый новый вход.
"""
from __future__ import annotations
import asyncio
import logging
import math
import re
import sqlite3
import time
from collections import Counter, defaultdict
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

from config import ALL_COINS, settings
from src import binance_feed, pm_api, runtime_state as rt, storage

log = logging.getLogger("wallets")

TF_SEC = {"5m": 300, "15m": 900, "1h": 3600, "4h": 14400, "1d": 86400}
TF_ORDER = ("5m", "15m", "1h", "4h", "1d")
TF_NAME = {"5m": "5 мин", "15m": "15 мин", "1h": "час", "4h": "4 часа", "1d": "день"}
COIN_NAMES = {"bitcoin": "btc", "ethereum": "eth", "solana": "sol", "xrp": "xrp", "dogecoin": "doge",
              "hyperliquid": "hype", "bnb": "bnb"}
NAME_OF = {v: k for k, v in COIN_NAMES.items()}
MONTH_NAMES = ("january", "february", "march", "april", "may", "june", "july", "august", "september", "october",
               "november", "december")
MONTHS = {m: i for i, m in enumerate(MONTH_NAMES, 1)}
ET = ZoneInfo("America/New_York")
_NAMES = "|".join(COIN_NAMES)
R_SHORT = re.compile(r"^(btc|eth|sol|xrp|doge|hype|bnb)-updown-(5m|15m|1h|4h|1d)-(\d{9,11})$")
R_HOURLY = re.compile(rf"^({_NAMES})-up-or-down-([a-z]+)-(\d{{1,2}})-(\d{{1,2}})(am|pm)-et$")
R_DAILY = re.compile(rf"^({_NAMES})-up-or-down-on-([a-z]+)-(\d{{1,2}})(?:-(\d{{4}}))?$")
R_WALLET = re.compile(r"0x[0-9a-fA-F]{40}")
SLICE = 900                         # кусок времени (по концу рынков) за один запрос к Gamma
FRESH_SEC = 3600                    # кусок моложе часа ещё досматриваем: рынки закрываются и решаются не сразу
RECHECK_SEC = 600                   # … не чаще раза в 10 мин
VOID_SEC = 2 * 86400                # рынок так и не решился за двое суток — пропускаем
PROCESS_LAG = 900                   # сделки рынка берём через 15 мин после конца: Data API догружает их с опозданием
MAX_T = 99.0
RAW_KEEP = 20000                    # сырых сделок на кошелёк (⭐ и «разобрать») — не больше

state = {"slices": None, "last_score": 0.0, "score_sec": 0.0, "last_pending": 0.0, "processed": 0, "batches": 0,
         "splits": 0, "last_batch": 0.0, "last_error": "", "last_error_ts": 0.0, "profiling": "", "last_house": 0.0,
         "since_score": 0, "date_only": 0, "started": time.time()}
profile_queue: list[str] = []       # 🔬 «разобрать сейчас» из меню и новые ⭐ — вперёд очереди
_bsize: dict = {}                   # (монета, таймфрейм) → сколько рынков в пачке
_notify = None


def coins() -> list[str]:
    want = [c.strip().lower() for c in (settings.SCAN_COINS or "").split(",") if c.strip()]
    return [c for c in ALL_COINS if c in want] or list(ALL_COINS)


def tfs() -> list[str]:
    want = [t.strip().lower() for t in (settings.SCAN_TFS or "").split(",") if t.strip()]
    return [t for t in TF_ORDER if t in want] or list(TF_ORDER)


def needs() -> dict:
    out = {"5m": 100, "15m": 60, "1h": 40, "4h": 20, "1d": 10}
    for part in (settings.SCAN_NEED or "").split(","):
        if ":" in part:
            k, v = part.split(":", 1)
            try:
                out[k.strip().lower()] = max(1, int(float(v)))
            except ValueError:
                pass
    return out


def days() -> int:
    return max(1, int(settings.SCAN_DAYS))


def fee_rate(coin: str, tf: str = "5m") -> float:
    """Комиссия тейкера Polymarket: 0.05 — только BTC 5 и 15 мин, все остальные крипто-рынки — 0.01."""
    return float(settings.TAKER_FEE_BTC if coin == "btc" and tf in ("5m", "15m") else settings.TAKER_FEE_OTHER)


def short(w: str) -> str:
    return f"{w[:6]}…{w[-4:]}" if w and len(w) > 12 else (w or "?")


MK = ("рынок", "рынка", "рынков")
ST = ("стратегия", "стратегии", "стратегий")
BT = ("пачка", "пачки", "пачек")


def plural(n, forms: tuple) -> str:
    n = abs(int(n or 0))
    if n % 10 == 1 and n % 100 != 11:
        return forms[0]
    if 2 <= n % 10 <= 4 and not 12 <= n % 100 <= 14:
        return forms[1]
    return forms[2]


def nmk(n) -> str:
    """«1 рынок», «3 рынка», «1582 рынка», «11 рынков»."""
    return f"{num(n)} {plural(n, MK)}"


def num(v, digits: int = 0) -> str:
    """Число с пробелами между тысячами: 79 716."""
    return f"{float(v or 0):,.{digits}f}".replace(",", " ")


def money(v: float) -> str:
    v = float(v or 0)
    return ("+" if v > 0 else "−" if v < 0 else "") + "$" + num(abs(v))


def mmss(sec) -> str:
    sec = int(round(float(sec or 0)))
    sign = "−" if sec < 0 else ""
    sec = abs(sec)
    if sec >= 3600:
        return f"{sign}{sec // 3600}:{sec % 3600 // 60:02d}:{sec % 60:02d}"
    return f"{sign}{sec // 60}:{sec % 60:02d}"


def ago(sec) -> str:
    sec = max(0, int(sec or 0))
    if sec < 90:
        return f"{sec} с"
    if sec < 5400:
        return f"{sec // 60} мин"
    if sec < 2 * 86400:
        return f"{sec / 3600:.1f} ч"
    return f"{sec / 86400:.1f} дн"


def _ts(v) -> int | None:
    if v is None or v == "":
        return None
    if isinstance(v, (int, float)):
        return int(v / 1000 if v > 1e12 else v)
    s = str(v).strip().replace("Z", "+00:00")
    try:
        d = datetime.fromisoformat(s)
    except ValueError:
        try:
            d = datetime.fromisoformat(s[:10])
        except ValueError:
            return None
    if d.tzinfo is None:
        d = d.replace(tzinfo=timezone.utc)
    return int(d.timestamp())


# ------------------------------------------------------------- 🗺 рынки ----

def _et(year: int, mon: int, day: int, hour: int) -> int | None:
    try:
        return int(datetime(year, mon, day, hour, tzinfo=ET).timestamp())
    except ValueError:
        return None


def _nearest(mon: int, day: int, hour: int, ref: float, plus: int) -> int | None:
    """Время по ET без года → ближайшее к ref (начало + plus = конец)."""
    year = datetime.fromtimestamp(ref, timezone.utc).year
    cands = [t for t in (_et(y, mon, day, hour) for y in (year - 1, year, year + 1)) if t is not None]
    return min(cands, key=lambda st: abs(st + plus - ref)) if cands else None


def classify(slug: str, end_ts: int | None = None, now: float | None = None) -> dict | None:
    """Слаг рынка → {coin, tf, start, end} для крипто Up/Down; иначе None."""
    s = (slug or "").strip().lower()
    m = R_SHORT.match(s)
    if m:
        ts = int(m.group(3))
        return dict(coin=m.group(1), tf=m.group(2), start=ts, end=ts + TF_SEC[m.group(2)])
    m = R_HOURLY.match(s)
    if m:
        name, mon, day, hour, ampm = m.groups()
        if mon not in MONTHS or not 1 <= int(hour) <= 12:
            return None
        h = int(hour) % 12 + (12 if ampm == "pm" else 0)
        start = _nearest(MONTHS[mon], int(day), h, end_ts or now or time.time(), 3600)
        return None if start is None else dict(coin=COIN_NAMES[name], tf="1h", start=start, end=start + 3600)
    m = R_DAILY.match(s)
    if m:
        if m.group(2) not in MONTHS:
            return None
        end = int(end_ts) if end_ts else None
        if end is None:                         # без даты конца из Gamma — считаем по полудню ET (оценка)
            if m.group(4):
                end = _et(int(m.group(4)), MONTHS[m.group(2)], int(m.group(3)), 12)
            else:
                end = _nearest(MONTHS[m.group(2)], int(m.group(3)), 12, now or time.time(), 0)
        return None if end is None else dict(coin=COIN_NAMES[m.group(1)], tf="1d", start=end - 86400, end=end)
    return None


def updown(slug: str) -> bool:
    s = (slug or "").lower()
    return bool(R_SHORT.match(s) or R_HOURLY.match(s) or R_DAILY.match(s))


def hourly_slug(coin: str, start: int) -> str:
    d = datetime.fromtimestamp(start, ET)
    return (f"{NAME_OF[coin]}-up-or-down-{MONTH_NAMES[d.month - 1]}-{d.day}-{d.hour % 12 or 12}"
            f"{'am' if d.hour < 12 else 'pm'}-et")


def parse_market(m: dict, now: float | None = None) -> dict | None:
    """Рынок Gamma → строка wx_markets (крипто Up/Down наших монет и таймфреймов) или None."""
    slug = str(m.get("slug") or "")
    info = classify(slug, _ts(m.get("endDate") or m.get("end_date")), now)
    if not info or info["coin"] not in coins() or info["tf"] not in tfs():
        return None
    cid = m.get("conditionId") or m.get("condition_id")
    if not cid:
        return None
    outs = [str(x).strip().lower() for x in pm_api.parse_list(m.get("outcomes"))]
    up_idx = outs.index("up") if "up" in outs else 0
    winner = None
    try:
        p = [float(x) for x in pm_api.parse_list(m.get("outcomePrices"))]
        if len(p) == 2 and max(p) >= 0.999 and min(p) <= 0.001:
            winner = p.index(max(p))
    except (TypeError, ValueError):
        pass
    return dict(cid=str(cid), slug=slug, coin=info["coin"], tf=info["tf"], start=info["start"], end=info["end"],
                up_idx=up_idx, winner=winner, status="new" if winner is not None else "pending")


def window_starts(tf: str, a: int, b: int) -> list[int]:
    """Начала окон таймфрейма tf, которые кончаются в [a, b). 5m / 15m / 1h — по UTC; 4h — блоки с 0, 4, 8, 12, 16,
    20 ч по ET; день — с полудня ET до полудня ET (так их называет Polymarket: btc-updown-1d-<начало>)."""
    step = TF_SEC[tf]
    out = []
    if tf in ("5m", "15m", "1h"):
        e = ((a + step - 1) // step) * step
        while e < b:
            out.append(e - step)
            e += step
        return out
    h = (a - step) // 3600 * 3600
    while h + step < b:
        d = datetime.fromtimestamp(h, ET)
        if d.minute == 0 and (d.hour % 4 == 0 if tf == "4h" else d.hour == 12) and a <= h + step:
            out.append(h)
        h += 3600
    return out


def expected_slugs(t0: int, t1: int | None = None) -> list[str]:
    """Слаги рынков наших монет и таймфреймов, которые кончаются в [t0, t1) (по умолчанию — кусок 15 мин)."""
    t1 = t0 + SLICE if t1 is None else t1
    return [f"{coin}-updown-{tf}-{st}" for coin in coins() for tf in tfs() for st in window_starts(tf, t0, t1)]


def _slices() -> dict:
    if state["slices"] is None:
        state["slices"] = {int(r["t0"]): (r["status"], float(r["ts"] or 0))
                           for r in storage.conn().execute("SELECT t0, status, ts FROM wx_slices").fetchall()}
    return state["slices"]


def next_slice(now: float) -> int | None:
    """Самый свежий непросмотренный кусок (закончился ≥2 мин назад) не старше SCAN_DAYS дней."""
    done = _slices()
    h = int((now - 120 - SLICE) // SLICE) * SLICE
    edge = now - days() * 86400
    while h >= edge:
        st = done.get(h)
        if st is None or (st[0] == "partial" and now - st[1] >= RECHECK_SEC):
            return h
        h -= SLICE
    return None


async def discover_slice(t0: int, now: float) -> int:
    """Рынки, кончившиеся в куске [t0, t0 + 15 мин) — запросом по слагам (одним на кусок). Кусок моложе часа —
    ещё и не закрытые: запишем «без итога» и дождёмся итога перепроверкой. Кусок возрастом 1–3 ч — один раз
    сверяем со списком Gamma по дате конца: вдруг какой-то рынок назван не так, как мы ждём (счётчик — в 📡)."""
    age = now - (t0 + SLICE)
    fresh = age < FRESH_SEC
    rows = await pm_api.markets_by("slug", expected_slugs(t0), closed=("true", "false") if fresh else ("true",))
    mk = [x for x in (parse_market(r, now) for r in rows) if x and t0 <= x["end"] < t0 + SLICE + 60]
    if FRESH_SEC <= age < 3 * FRESH_SEC:
        have = {m["cid"] for m in mk}
        rows = await pm_api.closed_markets(t0, t0 + SLICE)
        extra = [x for x in (parse_market(r, now) for r in rows)
                 if x and x["cid"] not in have and t0 <= x["end"] < t0 + SLICE + 60]
        if extra:
            state["date_only"] += len(extra)
            log.info("🗺 по дате нашлись рынки, которых нет среди слагов: %s", ", ".join(x["slug"] for x in extra[:5]))
            mk += extra
    added = storage.wx_markets_add(mk, now)
    status = "partial" if fresh else "done"
    storage.wx_slice_set(t0, status, len(mk), now)
    _slices()[t0] = (status, now)
    return added


async def recheck_pending(now: float) -> int:
    """Рынки без итога: спросить Gamma ещё раз; не решился за двое суток — пропустить."""
    ms = storage.wx_markets_where("pending", 100, end_before=now - 60, oldest_first=True)
    if not ms:
        return 0
    got = await pm_api.markets_by("condition_ids", [m["cid"] for m in ms], closed=("true",))
    by = {x["cid"]: x for x in (parse_market(r, now) for r in got) if x}
    n = 0
    for m in ms:
        x = by.get(m["cid"])
        if x and x["winner"] is not None:
            storage.wx_market_resolve(m["cid"], x["winner"], x["up_idx"])
            n += 1
        elif now - m["end"] > VOID_SEC:
            storage.conn().execute("UPDATE wx_markets SET status='void' WHERE cid=?", (m["cid"],))
    return n


# ------------------------------------------------------------ 💱 сделки ----

class _Pos:
    __slots__ = ("bq", "bu", "sq", "su", "fb", "fs", "cash", "fee", "fills", "usd", "maker_usd", "nbuys", "name")

    def __init__(self):
        self.bq = [0.0, 0.0]        # куплено акций по исходам
        self.bu = [0.0, 0.0]        # заплачено за них, $
        self.sq = [0.0, 0.0]        # продано акций
        self.su = [0.0, 0.0]        # получено за продажи, $
        self.fb = [None, None]      # первая покупка (ts, цена)
        self.fs = [None, None]      # первая продажа (ts, цена)
        self.cash = self.fee = self.usd = self.maker_usd = 0.0
        self.fills = self.nbuys = 0
        self.name = ""


class Acc:
    """Итог каждого кошелька в каждом рынке — по мере прихода страниц сделок (порядок строк не важен).
    Продажа сверх купленного (акции из сплита) — короткая позиция: «деньги + акции выигравшего исхода» верно и для
    сплитов, и для слияний пар; вложено = покупки + (1 − цена) × проданное сверх купленного (это та же покупка
    другого исхода)."""

    def __init__(self, markets: dict, is_taker=None):
        self.markets, self.is_taker = markets, is_taker
        self.pos: dict = {}
        self.per: dict = {}         # рынок → [строк, {кошельки}, оборот $]

    def add(self, rows) -> None:
        for t in rows:
            m = self.markets.get(t["cid"])
            if m is None:
                continue
            q, p, oi = t["size"], t["price"], t["oi"]
            per = self.per.get(t["cid"])
            if per is None:
                per = self.per[t["cid"]] = [0, set(), 0.0]
            per[0] += 1
            per[1].add(t["wallet"])
            per[2] += p * q
            if m.get("winner") is None:
                continue
            key = (t["wallet"], t["cid"])
            a = self.pos.get(key)
            if a is None:
                a = self.pos[key] = _Pos()
            if t["side"] == "BUY":
                a.bq[oi] += q
                a.bu[oi] += p * q
                a.cash -= p * q
                a.nbuys += 1
                if a.fb[oi] is None or t["ts"] < a.fb[oi][0]:
                    a.fb[oi] = (t["ts"], p)
            else:
                a.sq[oi] += q
                a.su[oi] += p * q
                a.cash += p * q
                if a.fs[oi] is None or t["ts"] < a.fs[oi][0]:
                    a.fs[oi] = (t["ts"], p)
            if self.is_taker is None or self.is_taker(t):
                a.fee += fee_rate(m["coin"], m.get("tf", "5m")) * p * (1 - p) * q
            else:
                a.maker_usd += p * q
            a.usd += p * q
            a.fills += 1
            if not a.name:
                a.name = t.get("name") or t.get("pseudonym") or ""

    def results(self) -> dict:
        """(кошелёк, рынок) → pnl, cost, fee, fills, both, sold, first (ts, цена, исход — первый вход), …"""
        out = {}
        for (w, cid), a in self.pos.items():
            win = self.markets[cid]["winner"]
            cost, sides, first = 0.0, set(), None
            for o in (0, 1):
                cost += a.bu[o]
                if a.bq[o] > 0:
                    sides.add(o)
                    if a.fb[o] and (first is None or a.fb[o][0] < first[0]):
                        first = (a.fb[o][0], a.fb[o][1], o)
                excess = a.sq[o] - a.bq[o]
                if excess > 1e-9:
                    cost += (1 - a.su[o] / a.sq[o]) * excess
                    sides.add(1 - o)
                    if a.fs[o] and (first is None or a.fs[o][0] < first[0]):
                        first = (a.fs[o][0], 1 - a.fs[o][1], 1 - o)
            out[(w, cid)] = dict(
                pnl=a.cash - a.fee + a.bq[win] - a.sq[win], cost=cost, fee=a.fee, fills=a.fills,
                both=len(sides) > 1, sold=any(a.sq[o] > 0 and a.bq[o] > 0 for o in (0, 1)), first=first,
                usd=a.usd, maker_usd=a.maker_usd, nbuys=a.nbuys, name=a.name)
        return out


def market_results(rows: list[dict], markets: dict, is_taker=None) -> dict:
    acc = Acc(markets, is_taker)
    acc.add(rows)
    return acc.results()


def aggregate(res: dict, markets: dict) -> list[tuple]:
    """Итоги кошелёк × рынок → строки wx_wd (кошелёк, день, таймфрейм, монета)."""
    acc: dict = defaultdict(lambda: [0, 0.0, 0.0, 0.0, 0, 0.0, 0, 0, 0])
    for (w, cid), a in res.items():
        m = markets[cid]
        r = acc[(w, int(m["end"]) // 86400, m["tf"], m["coin"])]
        p = a["pnl"]
        r[0] += 1
        r[1] += p
        r[2] += p * p
        r[3] += a["cost"]
        r[4] += int(p > 0)
        r[5] += a["fee"]
        r[6] += a["fills"]
        r[7] += int(a["both"])
        r[8] += int(a["sold"])
    return [k + tuple(v) for k, v in acc.items()]


def _batch_cap() -> int:
    return max(1, min(20, int(settings.SCAN_BATCH)))


async def process_batch(now: float, group: tuple | None = None) -> int:
    """Пачка решённых рынков одной монеты и таймфрейма → итоги кошельков в базу. Не влезла в SCAN_MAX_PAGES
    страниц — ничего не пишем, пачку уменьшаем и повторяем. group — какие монеты берёт этот разборщик (их два:
    BTC и остальные, чтобы не брать одни и те же рынки)."""
    if group is not None and not group:
        return 0
    head = storage.wx_markets_where("new", 1, end_before=now - PROCESS_LAG, coins=group)
    if not head:
        return 0
    coin, tf = head[0]["coin"], head[0]["tf"]
    ms = storage.wx_markets_where("new", _bsize.get((coin, tf), _batch_cap()), end_before=now - PROCESS_LAG,
                                  coin=coin, tfs=[tf])
    by = {m["cid"]: m for m in ms}
    acc, st = Acc(by), {}
    max_pages = max(2, int(settings.SCAN_MAX_PAGES))
    async for page in pm_api.trade_pages(conditions=list(by), taker_only=True,
                                         min_usd=float(settings.SCAN_MIN_FILL_USD), max_pages=max_pages, status=st):
        acc.add(page)
    full = bool(st.get("full"))
    per_market = max(1, st.get("pages", 1)) / len(ms)
    _bsize[(coin, tf)] = max(1, min(_batch_cap(), int(max_pages / 3 / per_market)))
    if not full and len(ms) > 1:
        state["splits"] += 1
        return 1
    res = acc.results()
    names = {w: a["name"] for (w, _), a in res.items() if a["name"]}
    done = []
    for cid in by:
        per = acc.per.get(cid, [0, set(), 0.0])
        done.append((cid, per[0], len(per[1]), round(per[2], 2), full))
    storage.wx_commit_batch(done, aggregate(res, by), [(w, n, "") for w, n in names.items()], now)
    state["processed"] += len(ms)
    state["since_score"] += len(ms)
    state["batches"] += 1
    state["last_batch"] = now
    return len(ms)


# ------------------------------------------------------------- 🏆 оценка ----

def _quant(xs: list, f: float):
    xs = sorted(x for x in xs if x is not None)
    if not xs:
        return None
    k = (len(xs) - 1) * f
    lo = int(math.floor(k))
    hi = min(len(xs) - 1, lo + 1)
    return xs[lo] + (xs[hi] - xs[lo]) * (k - lo)


def judge(n: int, pnl: float, pnl2: float, cost: float, daily: list[tuple], need: int) -> dict:
    """Метрики стратегии и вердикт (why — первое невыполненное условие). daily — [(день, прибыль)] по порядку."""
    mean = pnl / n if n else 0.0
    var = max(0.0, pnl2 / n - mean * mean) if n else 0.0
    sd = math.sqrt(var)
    t = MAX_T if sd < 1e-9 else max(-MAX_T, min(MAX_T, mean / (sd / math.sqrt(n))))
    roi = pnl / cost * 100 if cost > 0 else (MAX_T if pnl > 0 else 0.0)
    act = [p for _, p in daily]
    good = sum(1 for p in act if p > 0) / len(act) * 100 if act else 0.0
    peak = cur = dd = 0.0
    for p in act:
        cur += p
        peak = max(peak, cur)
        dd = max(dd, peak - cur)
    dd_share = dd / pnl * 100 if pnl > 0 else 100.0
    half = len(act) // 2
    h1, h2 = sum(act[:half]), sum(act[half:])
    why = ""
    if n < need:
        why = f"мало рынков ({n} < {need})"
    elif pnl <= 0:
        why = "в минусе"
    elif cost < float(settings.SCAN_MIN_COST):
        why = f"мало вложено (${num(cost)})"
    elif roi < float(settings.SCAN_MIN_ROI):
        why = f"доходность {roi:.1f}%"
    elif t < float(settings.SCAN_MIN_T):
        why = f"может быть везением (t {t:.1f})"
    elif len(act) < MIN_DAYS:
        why = f"мало дней ({len(act)})"
    elif good < float(settings.SCAN_MIN_GOOD_DAYS):
        why = f"дней в плюсе {good:.0f}%"
    elif dd_share > float(settings.SCAN_MAX_DD):
        why = f"просадка {dd_share:.0f}% прибыли"
    elif h1 <= 0 or h2 <= 0:
        why = "одна из половин периода в минусе"
    return dict(n=n, pnl=round(pnl, 2), cost=round(cost, 2), roi=round(roi, 2), t=round(t, 2), days=len(act),
                good_days=round(good, 1), dd=round(dd_share, 1), pnl_h1=round(h1, 2), pnl_h2=round(h2, 2),
                passed=int(not why), why=why)


def score(c: sqlite3.Connection, now: float) -> list[dict]:
    """Все стратегии (кошелёк × таймфрейм) в плюсе и с достаточным числом рынков → метрики и вердикт."""
    day0 = int((now - days() * 86400) // 86400)
    need = needs()
    base = c.execute("SELECT wallet, tf, SUM(n) n, SUM(pnl) pnl, SUM(pnl2) pnl2, SUM(cost) cost, SUM(wins) wins, "
                     "SUM(both_) both_, SUM(sold) sold FROM wx_wd WHERE day>=? GROUP BY wallet, tf "
                     "HAVING SUM(n)>=? AND SUM(pnl)>0", (day0, min(need.values()))).fetchall()
    out = []
    for r in base:
        tf, n = r["tf"], int(r["n"])
        if n < need.get(tf, 10 ** 9):
            continue
        daily = [(int(x[0]), float(x[1])) for x in c.execute(
            "SELECT day, SUM(pnl) FROM wx_wd WHERE wallet=? AND tf=? AND day>=? GROUP BY day ORDER BY day",
            (r["wallet"], tf, day0)).fetchall()]
        j = judge(n, float(r["pnl"]), float(r["pnl2"]), float(r["cost"]), daily, need.get(tf, 1))
        cs = c.execute("SELECT coin, SUM(n) FROM wx_wd WHERE wallet=? AND tf=? AND day>=? GROUP BY coin "
                       "ORDER BY SUM(n) DESC", (r["wallet"], tf, day0)).fetchall()
        j.update(wallet=r["wallet"], tf=tf, winrate=round(int(r["wins"]) / n * 100, 1),
                 avg_cost=round(float(r["cost"]) / n, 2), both_share=round(int(r["both_"]) / n * 100, 1),
                 sold_share=round(int(r["sold"]) / n * 100, 1), coins=", ".join(f"{x[0]} {x[1]}" for x in cs),
                 ts=now, rank=None)
        out.append(j)
    ranked = sorted((x for x in out if x["passed"]), key=lambda x: (-x["t"], -x["pnl"]))
    for i, x in enumerate(ranked, 1):
        x["rank"] = i
    return out


def _score_job(now: float) -> list[dict]:
    path = storage.DB_PATH_USED
    if not path or path == ":memory:":
        return score(storage.conn(), now)
    c = sqlite3.connect(path, timeout=60)
    c.row_factory = sqlite3.Row
    try:
        return score(c, now)
    finally:
        c.close()


async def run_score(now: float) -> int:
    t0 = time.time()
    rows = await asyncio.get_running_loop().run_in_executor(None, _score_job, now)
    storage.wx_strat_replace(rows)
    state["last_score"] = now
    state["score_sec"] = time.time() - t0
    state["since_score"] = 0
    return sum(1 for r in rows if r["passed"])


# ------------------------------------------------------------ 🔬 паспорт ----

def _tkey(t: dict) -> tuple:
    return (t["tx"], t["cid"], t["oi"], t["side"], round(t["size"], 4), round(t["price"], 4))


def mark_roles(rows_all: list[dict], rows_taker: list[dict]) -> None:
    """Строки «все» минус строки «тейкер» = мейкерские."""
    left = Counter(_tkey(t) for t in rows_taker)
    for t in rows_all:
        k = _tkey(t)
        if left[k] > 0:
            t["role"] = "taker"
            left[k] -= 1
        else:
            t["role"] = "maker"


async def klines(coin: str, t0: int, t1: int) -> dict:
    """Минутные свечи Binance → {начало минуты (с): (open, high, low, close)}."""
    out: dict = {}
    sym = binance_feed.symbol_for(coin)
    t = int(t0 // 60 * 60)
    while t <= t1:
        try:
            df = await binance_feed.get_klines(sym, limit=1000, interval="1m", start_time_ms=t * 1000)
        except Exception as exc:  # noqa: BLE001 — без свечей паспорт будет без отрыва и хода цены
            log.info("🔬 свечи %s: %s", sym, exc)
            break
        if df is None or len(df) == 0:
            break
        for row in df.itertuples(index=False):
            out[int(row.open_time) // 1000] = (float(row.open), float(row.high), float(row.low), float(row.close))
        last = int(df["open_time"].iloc[-1]) // 1000
        if last < t:
            break
        t = last + 60
    return out


def price_at(kl: dict, ts: float) -> float | None:
    m = int(ts // 60 * 60)
    c = kl.get(m)
    if c:
        o, _h, _l, cl = c
        return o + (cl - o) * (ts - m) / 60.0
    p = kl.get(m - 60)
    return p[3] if p else None


def atr14(kl: dict, ts: float) -> float | None:
    m = int(ts // 60 * 60)
    trs = []
    for k in range(14, 0, -1):
        c, pc = kl.get(m - 60 * k), kl.get(m - 60 * (k + 1))
        if not c:
            continue
        tr = c[1] - c[2]
        if pc:
            tr = max(tr, abs(c[1] - pc[3]), abs(c[2] - pc[3]))
        trs.append(tr)
    return sum(trs) / len(trs) if len(trs) >= 7 else None


def context(kl: dict, ts: float, start: int, side: str) -> dict:
    """Обстановка на момент входа: отрыв цены от страйка (цена на начало окна) в % и ATR, ход за 1 и 5 мин.
    Знак — для купленной стороны: плюс = сторона сейчас выигрывает / цена идёт в её пользу. До начала окна
    страйка ещё нет — только ход."""
    out = dict(dist_pct=None, dist_atr=None, mom60=None, mom300=None)
    px = price_at(kl, ts)
    if not px:
        return out
    sgn = 1.0 if side == "UP" else -1.0
    for key, back in (("mom60", 60), ("mom300", 300)):
        p0 = price_at(kl, ts - back)
        if p0:
            out[key] = round((px - p0) / px * 100 * sgn, 4)
    s0 = kl.get(int(start // 60 * 60))
    if ts < start or not s0:
        return out
    strike = s0[0]
    out["dist_pct"] = round((px - strike) / strike * 100 * sgn, 4)
    a = atr14(kl, ts)
    if a:
        out["dist_atr"] = round((px - strike) / a * sgn, 3)
    return out


def passport(entries: list[dict], tf: str | None = None) -> dict:
    """Паспорт стратегии по входам кошелька (по рынку — первый вход, итог, обстановка)."""
    if not entries:
        return {}
    cnt = Counter(e["tf"] for e in entries)
    main = tf if tf in cnt else cnt.most_common(1)[0][0]
    E = sorted((e for e in entries if e["tf"] == main), key=lambda e: e["first_ts"])
    n = len(E)

    def q(key, f):
        return _quant([e.get(key) for e in E], f)

    usd = sum(e["usd"] for e in E)
    ctx = [e for e in E if e.get("dist_pct") is not None]
    lead = sum(1 for e in ctx if e["dist_pct"] > 0) / len(ctx) * 100 if ctx else None
    after_loss, after_win = [], []
    for a, b in zip(E, E[1:]):
        (after_loss if a["pnl"] <= 0 else after_win).append(b["cost"])
    mg = (sum(after_loss) / len(after_loss)) / (sum(after_win) / len(after_win)) \
        if after_loss and after_win and sum(after_win) > 0 else None
    hours = Counter(datetime.fromtimestamp(e["first_ts"], timezone.utc).hour for e in E)
    by_tf = {}
    for t_ in TF_ORDER:
        es = [e for e in entries if e["tf"] == t_]
        if es:
            by_tf[t_] = [len(es), round(sum(e["pnl"] for e in es), 2),
                         round(sum(1 for e in es if e["pnl"] > 0) / len(es) * 100, 1)]
    d = dict(
        tf=main, markets=n, all_markets=len(entries), by_tf=by_tf,
        coins=dict(Counter(e["coin"] for e in E).most_common()),
        pnl=round(sum(e["pnl"] for e in E), 2), cost=round(sum(e["cost"] for e in E), 2),
        winrate=round(sum(1 for e in E if e["pnl"] > 0) / n * 100, 1),
        maker=round(sum(e["maker_usd"] for e in E) / usd * 100, 1) if usd else 0.0,
        up=round(sum(1 for e in E if e["side"] == "UP") / n * 100, 1),
        t10=q("t_left", .1), t50=q("t_left", .5), t90=q("t_left", .9),
        p10=q("price", .1), p50=q("price", .5), p90=q("price", .9),
        fav=round(sum(1 for e in E if (e["price"] or 0) >= 0.5) / n * 100, 1),
        lead=None if lead is None else round(lead, 1), ctx=len(ctx),
        d10=q("dist_pct", .1), d50=q("dist_pct", .5), d90=q("dist_pct", .9),
        a10=q("dist_atr", .1), a50=q("dist_atr", .5), a90=q("dist_atr", .9),
        m60=q("mom60", .5), m300=q("mom300", .5),
        hold=round(sum(1 for e in E if not e["sold"]) / n * 100, 1),
        both=round(sum(1 for e in E if e["both_"]) / n * 100, 1),
        buys=q("buys", .5), stake=q("cost", .5), martingale=None if mg is None else round(mg, 2),
        hours=[h for h, _ in hours.most_common(4)],
    )
    tags = []
    if d["maker"] >= 50:
        tags.append("мейкер (лимитки в стакане — повторить трудно)")
    if d["t50"] is not None:
        share = d["t50"] / TF_SEC[main]
        if d["t50"] <= 15:
            tags.append("входит в последние секунды (нужна скорость)")
        else:
            tags.append("поздний вход" if share <= 0.3 else "ранний вход" if share >= 0.8 else "вход в середине окна")
    if d["p50"] is not None:
        tags.append("берёт фаворита" if d["p50"] >= 0.8 else "дешёвые «лотереи»" if d["p50"] <= 0.2 else
                    "около 50/50" if 0.4 <= d["p50"] <= 0.6 else "")
    if lead is not None:
        tags.append("по ходу цены" if lead >= 80 else "против хода цены" if lead <= 20 else "")
    if d["both"] >= 50:
        tags.append("берёт обе стороны")
    if d["hold"] <= 50:
        tags.append("продаёт до конца окна")
    if mg and mg >= 1.5:
        tags.append("после проигрыша повышает ставку")
    d["tags"] = [t for t in tags if t]
    rule = dict(t_from=d["t90"], t_to=d["t10"], price_lo=d["p10"], price_hi=d["p90"])
    if lead is not None and lead >= 80:
        rule.update(min_dist=d["d10"], min_atr=d["a10"])
    d["rule"] = rule
    return d


def trade_row(wallet: str, t: dict, m: dict | None, side: str | None = None, kl: dict | None = None) -> dict:
    """Сделка → строка wx_trades (m — рынок или результат classify). Покупкам — обстановка."""
    row = dict(wallet=wallet, ts=t["ts"], cid=t["cid"], slug=t["slug"], coin=m and m["coin"], tf=m and m["tf"],
               t_left=(m["end"] - t["ts"]) if m else None, outcome=t["outcome"], side=t["side"], price=t["price"],
               size=t["size"], role=t.get("role"), tx=t["tx"])
    if m and kl and side and t["side"] == "BUY" and m["tf"] != "1d":
        c = context(kl, t["ts"], m["start"], side)
        row.update(dist_pct=c["dist_pct"], dist_atr=c["dist_atr"], mom60=c["mom60"])
    return row


async def _coin_klines(items: list[tuple], extra: int = 0) -> dict:
    """[(монета, начало окна, время сделки)] → {монета: свечи} на нужный отрезок (без дневных)."""
    span: dict = {}
    for coin, start, ts in items:
        a, b = span.get(coin, (10 ** 12, 0))
        span[coin] = (min(a, start, ts), max(b, ts))
    out = {}
    for coin, (a, b) in span.items():
        out[coin] = await klines(coin, int(a) - 1200, int(b) + 60 + extra)
    return out


async def build_profile(wallet: str, now: float, keep_raw: bool = False) -> dict:
    """Все сделки кошелька за PROFILE_DAYS дней (и мейкерские) → входы по рынкам с обстановкой → паспорт."""
    state["profiling"] = wallet
    try:
        start = int(now - max(1, int(settings.PROFILE_DAYS)) * 86400)
        pages = max(1, int(settings.PROFILE_MAX_PAGES))
        left: Counter = Counter()
        async for page in pm_api.trade_pages(user=wallet, taker_only=True, start=start, max_pages=pages):
            for t in page:
                if t["wallet"] == wallet and updown(t["slug"]):
                    left[_tkey(t)] += 1
        rows, st, ends = [], {}, []
        async for page in pm_api.trade_pages(user=wallet, taker_only=False, start=start, max_pages=pages, status=st):
            if page:
                ends += [page[0]["ts"], page[-1]["ts"]]
            rows += [t for t in page if t["wallet"] == wallet and updown(t["slug"])]
        full = bool(st.get("full"))
        for t in rows:
            k = _tkey(t)
            if left[k] > 0:
                t["role"] = "taker"
                left[k] -= 1
            else:
                t["role"] = "maker"
        cut = 0
        if not full and ends:                        # дочитать не успели — рынки на обрезанном краю выкидываем
            span: dict = {}
            for t in rows:
                a, b = span.get(t["cid"], (t["ts"], t["ts"]))
                span[t["cid"]] = (min(a, t["ts"]), max(b, t["ts"]))
            newest_first = ends[0] >= ends[-1]
            edge = ends[-1]
            bad = {c for c, (a, b) in span.items() if (a <= edge + 60 if newest_first else b >= edge - 60)}
            cut = len(bad)
            rows = [t for t in rows if t["cid"] not in bad]
        markets, miss = {}, []
        for cid in sorted({t["cid"] for t in rows}):
            m = storage.wx_market_get(cid)
            if m:
                markets[cid] = m
            else:
                miss.append(cid)
        if miss:
            got = await pm_api.markets_by("condition_ids", miss, closed=("true",))
            new = [x for x in (parse_market(r, now) for r in got) if x]
            storage.wx_markets_add(new, now)
            markets.update({x["cid"]: x for x in new})
        markets = {c: m for c, m in markets.items() if m.get("winner") is not None}
        rows = [t for t in rows if t["cid"] in markets]
        res = market_results(rows, markets, is_taker=lambda t: t.get("role") == "taker")
        entries = []
        for (_w, cid), a in res.items():
            if not a["first"]:
                continue
            m = markets[cid]
            ts0, p0, oi0 = a["first"]
            entries.append(dict(
                wallet=wallet, cid=cid, slug=m["slug"], coin=m["coin"], tf=m["tf"], start=m["start"], end=m["end"],
                first_ts=ts0, t_left=m["end"] - ts0, side="UP" if oi0 == m["up_idx"] else "DOWN", price=round(p0, 4),
                cost=round(a["cost"], 2), pnl=round(a["pnl"], 2), win=int(a["pnl"] > 0),
                maker_share=round(a["maker_usd"] / a["usd"] * 100, 1) if a["usd"] else 0.0,
                both_=int(a["both"]), sold=int(a["sold"]), buys=a["nbuys"], usd=a["usd"], maker_usd=a["maker_usd"]))
        kls = await _coin_klines([(e["coin"], e["start"], e["first_ts"]) for e in entries if e["tf"] != "1d"])
        for e in entries:
            if e["tf"] != "1d" and kls.get(e["coin"]):
                e.update(context(kls[e["coin"]], e["first_ts"], e["start"], e["side"]))
        top = sorted(storage.wx_strat_for(wallet), key=lambda x: (-int(x["passed"] or 0), -float(x["t"] or 0)))
        d = passport(entries, top[0]["tf"] if top else None)
        d.update(full=full, cut=cut, fills=len(rows), days=int(settings.PROFILE_DAYS))
        storage.wx_prof_set(wallet, d, entries, now)
        if keep_raw and rows:
            raw = []
            for t in sorted(rows, key=lambda t: -t["ts"])[:RAW_KEEP]:
                m = markets[t["cid"]]
                raw.append(trade_row(wallet, t, m, "UP" if t["oi"] == m["up_idx"] else "DOWN", kls.get(m["coin"])))
            storage.wx_trades_add(raw)
        return d
    finally:
        state["profiling"] = ""


def profile_targets(now: float) -> list[str]:
    """Кого разбирать: сначала заказанные из меню, потом ⭐ и лучшие — у кого паспорт старше PROFILE_EVERY_H."""
    out = []
    for w in list(profile_queue):
        if w not in out:
            out.append(w)
    want = [x["wallet"] for x in storage.wx_watch_list()]
    want += [x["wallet"] for x in storage.wx_strat_list(limit=max(0, int(settings.SCAN_PROFILE_TOP)))]
    for w in want:
        p = storage.wx_prof_get(w)
        if w not in out and (not p or now - p.get("_ts", 0) >= float(settings.PROFILE_EVERY_H) * 3600):
            out.append(w)
    return out


# ---------------------------------------------------------- ⭐ наблюдение ----

async def watch_poll(now: float) -> int:
    """Новые сделки ⭐ кошельков → wx_trades (покупкам — обстановка); 🔔 — сообщение на каждый новый вход."""
    total = 0
    for w in storage.wx_watch_list():
        wallet = w["wallet"]
        last = int(w["last_ts"] or 0)
        start = max(last - 300, int(now - 86400)) if last else int(now - 3600)

        def mine(t, _w=wallet):
            return t["wallet"] == _w

        rows, _ = await pm_api.trades(user=wallet, taker_only=False, start=start, max_pages=5, keep=mine)
        if not rows:
            continue
        tk, _ = await pm_api.trades(user=wallet, taker_only=True, start=start, max_pages=5, keep=mine)
        mark_roles(rows, tk)
        seen = storage.wx_seen_cids(wallet, list({t["cid"] for t in rows}))
        info = {t["cid"]: classify(t["slug"], None, now) for t in rows}
        buys = [(i["coin"], i["start"], t["ts"]) for t in rows if (i := info[t["cid"]]) and t["side"] == "BUY"
                and i["tf"] != "1d"]
        kls = await _coin_klines(buys) if buys else {}
        out, news = [], []
        for t in sorted(rows, key=lambda t: t["ts"]):
            i = info[t["cid"]]
            if not i:                                   # не крипто Up/Down — не храним
                continue
            side = "UP" if t["outcome"].strip().lower() == "up" else "DOWN"
            row = trade_row(wallet, t, i, side, kls.get(i["coin"]))
            if t["side"] == "BUY" and t["cid"] not in seen:
                seen.add(t["cid"])
                if t["ts"] >= now - 600:
                    news.append(row)
            out.append(row)
        total += storage.wx_trades_add(out)
        storage.wx_watch_update(wallet, last_ts=max(t["ts"] for t in rows))
        if w.get("notify") and _notify:
            for r in news[-5:]:
                try:
                    await _notify(entry_line(r))
                except Exception as exc:  # noqa: BLE001
                    log.warning("⭐ сообщение: %s", exc)
    return total


def entry_line(r: dict) -> str:
    nm = storage.wx_name(r["wallet"])
    s = (f"⭐ {short(r['wallet'])}{f' «{nm}»' if nm else ''}: {'купил' if r['side'] == 'BUY' else 'продал'} "
         f"{r['outcome']} {(r['coin'] or '?').upper()} {TF_NAME.get(r['tf'], r['tf'] or '')} по {r['price']:.2f}, "
         f"${num(r['price'] * r['size'])}")
    if r.get("t_left") is not None:
        s += f", за {mmss(r['t_left'])} до конца"
    if r.get("dist_pct") is not None:
        s += f"; отрыв {r['dist_pct']:+.2f}%" + (f" / {r['dist_atr']:+.1f} ATR" if r.get("dist_atr") is not None
                                                  else "")
    if r.get("role") == "maker":
        s += " (лимиткой)"
    return s


# --------------------------------------------------------------- тексты ----

def _strat_line(i: int, s: dict) -> str:
    nm = storage.wx_name(s["wallet"])
    return (f"{i}. {short(s['wallet'])}{f' «{nm[:18]}»' if nm else ''} — {TF_NAME.get(s['tf'], s['tf'])}: "
            f"{nmk(s['n'])}, {money(s['pnl'])} ({s['roi']:+.1f}%), выигрышей {s['winrate']:.0f}%, "
            f"t {s['t']:.1f}, дней в плюсе {s['good_days']:.0f}%")


MIN_DAYS = 4                        # меньше 4 дней с входами — «мало дней» (см. judge)


def history_days(now: float) -> float:
    c = storage.wx_counts()
    return min(days(), (now - c["oldest_done"]) / 86400) if c["oldest_done"] else 0.0


def wait_hint(now: float) -> str:
    back = history_days(now)
    if back >= MIN_DAYS:
        return ""
    return (f"⏳ Пройти отбор можно, когда история будет от {MIN_DAYS} дней (сейчас {back:.1f}): нужен плюс в разные "
            "дни, а не за одну удачную ночь. Пока догружается история, оценка — каждые 5 мин.")


def progress_lines(now: float | None = None) -> list[str]:
    now = time.time() if now is None else now
    c = storage.wx_counts()
    parts = []
    for tf in tfs():
        b = c["by"].get(tf, {})
        done = b.get("done", (0, None))[0]
        wait = b.get("new", (0, None))[0]
        parts.append(f"{TF_NAME[tf]} {done}" + (f" (+{wait} в очереди)" if wait else ""))
    out = ["Рынков разобрано: " + ", ".join(parts)]
    if c["oldest_done"]:
        back = min(days(), (now - c["oldest_done"]) / 86400)
        out.append(f"История: {back:.1f} из {days()} дн · кошельков в базе: {num(c['wallets'])}")
    return out


def main_text(now: float | None = None) -> str:
    now = time.time() if now is None else now
    on = rt.get("scan_on")
    lines = ["🔎 Сканер кошельков — ищу, кто стабильно зарабатывает на крипте Up/Down (5 мин, 15 мин, час, 4 часа, "
             "день), чтобы разобрать и повторить его правило.", "",
             f"Статус: {'✅ работает' if on else '⏸ на паузе'}"] + progress_lines(now)
    if state["last_score"]:
        n = storage.wx_strat_count()
        lines.append(f"Прошли отбор: {n} {plural(n, ST)} (оценка {ago(now - state['last_score'])} назад)")
    else:
        lines.append("Оценка — после первых разобранных рынков")
    hint = wait_hint(now)
    if hint:
        lines.append(hint)
    top = storage.wx_strat_list(limit=3)
    if top:
        lines += ["", "Лучшие:"] + [_strat_line(i, s) for i, s in enumerate(top, 1)]
    nw = len(storage.wx_watch_list())
    if nw:
        lines += ["", f"⭐ Наблюдаю: {nw}"]
    return "\n".join(lines)


TOP_PER_PAGE = 8


def top_text(tf: str | None, page: int, order: str = "t") -> tuple[str, list[dict]]:
    total = storage.wx_strat_count(tf)
    rows = storage.wx_strat_list(tf, order=order, limit=TOP_PER_PAGE, offset=page * TOP_PER_PAGE)
    head = (f"🏆 Прошли отбор — {TF_NAME.get(tf, tf) if tf else 'все таймфреймы'}: {total} · по "
            f"{'прибыли' if order == 'pnl' else 'надёжности (t)'}")
    if not rows:
        near = storage.wx_strat_list(tf, passed_only=False, order="pnl", limit=5)
        txt = head + "\n\nПока никто не прошёл все условия."
        hint = wait_hint(time.time())
        if hint:
            txt += "\n" + hint
        if near:
            txt += "\n\nБлиже всех (что не так):\n" + "\n".join(
                f"{i}. {short(s['wallet'])} {TF_NAME.get(s['tf'], s['tf'])}: {nmk(s['n'])}, {money(s['pnl'])} — "
                f"{s['why']}" for i, s in enumerate(near, 1))
            return txt, near
        return txt, []
    lines = [head, ""] + [_strat_line(page * TOP_PER_PAGE + i, s) for i, s in enumerate(rows, 1)]
    lines += ["", "Нажми номер — карточка кошелька с паспортом стратегии."]
    return "\n".join(lines), rows


def _pp(v, fmt="{:.2f}") -> str:
    return "—" if v is None else fmt.format(v)


def passport_lines(p: dict) -> list[str]:
    if not p or not p.get("markets"):
        return ["🔬 Паспорт: за последние дни входов в крипто Up/Down нет."] if p else []
    tf = p["tf"]
    out = [f"🔬 Паспорт ({TF_NAME.get(tf, tf)}, сделки за {p.get('days', '?')} дн, рынков {p['markets']}"
           + (", дочитал не всё — у кошелька очень много сделок" if p.get("full") is False else "") + "):"]
    if p.get("tags"):
        out.append("  " + ", ".join(p["tags"]))
    out.append(f"  монеты: {', '.join(f'{k.upper()} {v}' for k, v in p['coins'].items())}; итог {money(p['pnl'])}, "
               f"выигрышей {p['winrate']:.0f}%, лимитками {p['maker']:.0f}% объёма, на Up {p.get('up', 0):.0f}%")
    out.append(f"  вход: за {mmss(p['t50'])} до конца (обычно {mmss(p['t10'])}–{mmss(p['t90'])}), цена "
               f"{_pp(p['p50'])} ({_pp(p['p10'])}–{_pp(p['p90'])}); на фаворита {p['fav']:.0f}%")
    if p.get("ctx"):
        out.append(f"  на ведущую сторону: {_pp(p['lead'], '{:.0f}')}%; отрыв от страйка {_pp(p['d50'], '{:+.2f}')}% "
                   f"({_pp(p['d10'], '{:+.2f}')}…{_pp(p['d90'], '{:+.2f}')}), {_pp(p['a50'], '{:+.1f}')} ATR "
                   f"({_pp(p['a10'], '{:+.1f}')}…{_pp(p['a90'], '{:+.1f}')}); ход Binance за минуту "
                   f"{_pp(p['m60'], '{:+.3f}')}%, за 5 мин {_pp(p['m300'], '{:+.3f}')}%")
    out.append(f"  держит до конца {p['hold']:.0f}%, обе стороны {p['both']:.0f}%, покупок в рынке "
               f"{_pp(p['buys'], '{:.0f}')}, ставка ~${num(p['stake']) if p.get('stake') is not None else '—'}"
               + (f", после проигрыша ставка ×{p['martingale']:.2f}" if p.get("martingale") else ""))
    if p.get("hours"):
        out.append(f"  чаще всего входит (UTC): {', '.join(f'{h}:00' for h in p['hours'])}")
    other = {k: v for k, v in (p.get("by_tf") or {}).items() if k != tf}
    if other:
        out.append("  другие таймфреймы: " + ", ".join(f"{TF_NAME.get(k, k)} {nmk(v[0])} {money(v[1])}"
                                                      for k, v in other.items()))
    r = p.get("rule") or {}
    if r.get("t_from") is not None:
        s = (f"  📐 правило для повтора: вход за {mmss(r['t_from'])}–{mmss(r['t_to'])} до конца, цена "
             f"{_pp(r['price_lo'])}–{_pp(r['price_hi'])}")
        if r.get("min_dist") is not None:
            s += f", отрыв ≥{r['min_dist']:.2f}%" + (f" и ≥{r['min_atr']:.1f} ATR" if r.get("min_atr") is not None
                                                     else "")
        out.append(s)
    return out


def wallet_text(wallet: str, now: float | None = None) -> str:
    now = time.time() if now is None else now
    nm = storage.wx_name(wallet)
    lines = [f"👛 {wallet}" + (f" «{nm}»" if nm else ""), f"polymarket.com/profile/{wallet}", ""]
    ss = storage.wx_strat_for(wallet)
    if ss:
        lines.append(f"За {days()} дн по таймфреймам (только сделки тейкером):")
        for s in ss:
            mark = "✅" if s["passed"] else "⚪"
            lines.append(f"{mark} {TF_NAME.get(s['tf'], s['tf'])}: {nmk(s['n'])} ({s['coins']}), {money(s['pnl'])} "
                         f"на ${num(s['cost'])} ({s['roi']:+.1f}%), выигрышей {s['winrate']:.0f}%, t {s['t']:.1f}, "
                         f"дней в плюсе {s['good_days']:.0f}%, просадка {s['dd']:.0f}% прибыли, половины "
                         f"{money(s['pnl_h1'])} / {money(s['pnl_h2'])}"
                         + (f" — {s['why']}" if s["why"] else ""))
    else:
        lines.append("В оценке его нет: мало рынков или не в плюсе (или сканер ещё не дошёл до его рынков).")
    p = storage.wx_prof_get(wallet)
    if state["profiling"] == wallet:
        lines += ["", "🔬 Разбираю сделки… (обнови через минуту)"]
    elif p:
        lines += [""] + passport_lines(p) + [f"  (паспорт {ago(now - p['_ts'])} назад)"]
    elif wallet in profile_queue:
        lines += ["", "🔬 В очереди на разбор…"]
    else:
        lines += ["", "🔬 Паспорта ещё нет — нажми «Разобрать»."]
    tr = storage.wx_trades_for(wallet, 5)
    if tr:
        lines += ["", "Последние сделки:"] + [
            f"  {datetime.fromtimestamp(t['ts'], timezone.utc).strftime('%d.%m %H:%M')} UTC "
            f"{'купил' if t['side'] == 'BUY' else 'продал'} {t['outcome']} {(t['coin'] or '?').upper()} "
            f"{TF_NAME.get(t['tf'], t['tf'] or '')} "
            f"по {t['price']:.2f} × {t['size']:.0f}" + (f" (за {mmss(t['t_left'])})" if t.get("t_left") is not None
                                                       else "") for t in tr]
    return "\n".join(lines)


def watch_text() -> str:
    ws = storage.wx_watch_list()
    lines = [f"⭐ Наблюдение ({len(ws)} из {int(settings.WATCH_MAX)}): каждая сделка — в базу с обстановкой; 🔔 — "
             "сообщение на каждый новый вход.", ""]
    for w in ws:
        nm = storage.wx_name(w["wallet"])
        last = storage.wx_trades_for(w["wallet"], 1)
        when = datetime.fromtimestamp(last[0]["ts"], timezone.utc).strftime("%d.%m %H:%M UTC") if last else "сделок нет"
        lines.append(f"{'🔔' if w['notify'] else '🔕'} {short(w['wallet'])}{f' «{nm}»' if nm else ''} — последняя: {when}")
    if not ws:
        lines.append("Пока никого.")
    lines += ["", "Добавить: пришли адрес кошелька (0x…) сообщением или нажми ⭐ в карточке кошелька."]
    return "\n".join(lines)


def status_text(now: float | None = None) -> str:
    now = time.time() if now is None else now
    st = pm_api.stats
    done = _slices()
    edge = now - days() * 86400
    nslices = int(days() * 86400 // SLICE)
    seen = sum(1 for t0 in done if t0 >= edge)
    lines = ["📡 Сканер", ""] + progress_lines(now) + [
        f"Просмотрено 15-минутных кусков: {min(seen, nslices)} из {nslices}",
        f"С запуска: разобрано {nmk(state['processed'])} за {state['batches']} {plural(state['batches'], BT)}"
        + (f" (пачек не влезло и уменьшено: {state['splits']})" if state["splits"] else ""),
        f"Запросов к API: {num(st['calls'])}, ошибок {num(st['errors'])}, «слишком часто» (429) {st['r429']}"
        + (f", замедление ×{st['slow']:.1f}" if st["slow"] > 1.05 else "")]
    if st["last_error"]:
        lines.append(f"Последняя ошибка API ({ago(now - st['last_error_ts'])} назад): {st['last_error']}")
    if state["date_only"]:
        lines.append(f"🗺 Рынков нашлось только по дате (не по слагу): {state['date_only']} — пришли скрин, поправлю")
    if state["last_error"]:
        lines.append(f"Ошибка сканера ({ago(now - state['last_error_ts'])} назад): {state['last_error']}")
    if state["last_score"]:
        lines.append(f"Оценка: {ago(now - state['last_score'])} назад, считалась {state['score_sec']:.1f} с; "
                     f"прошли отбор {storage.wx_strat_count()}")
    if state["profiling"]:
        lines.append(f"🔬 Сейчас разбираю: {short(state['profiling'])}")
    if profile_queue:
        lines.append(f"🔬 В очереди: {len(profile_queue)}")
    if storage.DB_WAS_NEW:
        lines.append("⚠️ База создана заново при этом запуске — без постоянного тома на /app/data история "
                     "пропадает при каждом деплое.")
    return "\n".join(lines)


def criteria_text() -> str:
    nd = needs()
    return "\n".join([
        f"📋 Отбор стратегии (кошелёк × таймфрейм) за {days()} дн:",
        "• рынков не меньше: " + ", ".join(f"{TF_NAME[t]} {nd[t]}" for t in TF_ORDER if t in nd),
        f"• вложено от ${num(settings.SCAN_MIN_COST)}, прибыль от {float(settings.SCAN_MIN_ROI):g}% к вложенному",
        f"• проверка на везение: t = средняя прибыль на рынок / её разброс × √рынков ≥ {float(settings.SCAN_MIN_T):g} "
        "(отсекает тех, кому просто повезло)",
        f"• дней в плюсе от {float(settings.SCAN_MIN_GOOD_DAYS):g}%, просадка не больше "
        f"{float(settings.SCAN_MAX_DD):g}% прибыли, плюс и в первой, и во второй половине периода",
        "",
        f"Считаю сделки тейкеров от ${float(settings.SCAN_MIN_FILL_USD):g} с комиссией (BTC 5 и 15 мин "
        f"{float(settings.TAKER_FEE_BTC):g}, остальные {float(settings.TAKER_FEE_OTHER):g} × p × (1 − p) на акцию). "
        "Чистых мейкеров (лимитки в стакане) так не видно — но их нам и не повторить; кто смешивает, у того в "
        "паспорте видно все сделки и долю лимиток.",
        "Монеты: " + ", ".join(c.upper() for c in coins()) + " · таймфреймы: " + ", ".join(TF_NAME[t] for t in tfs()),
        "Поменять — переменными SCAN_* в Coolify.",
    ])


def report_text(now: float | None = None) -> str:
    now = time.time() if now is None else now
    lines = ["🔎 Сканер кошельков — сводка", ""] + progress_lines(now)
    n = storage.wx_strat_count()
    lines.append(f"Прошли отбор: {n} {plural(n, ST)}")
    top = storage.wx_strat_list(limit=5)
    if top:
        lines += [""] + [_strat_line(i, s) for i, s in enumerate(top, 1)]
    lines += ["", "Подробнее — /menu → 🏆 Топ; всё одним архивом — 📤 Файлы."]
    return "\n".join(lines)


def find_wallet(text: str) -> str | None:
    m = R_WALLET.search(text or "")
    return m.group(0).lower() if m else None


# ------------------------------------------------------ 🔌 проверка API ----

async def api_check(now: float | None = None) -> str:
    """После запуска: отвечают ли Gamma, Data API и Binance и понимаем ли мы их ответы (одна строка на сервис)."""
    now = time.time() if now is None else now
    lines = ["🔌 Проверка API:"]
    t0 = int((now - 1800) // SLICE) * SLICE
    found = []
    try:
        rows = await pm_api.closed_markets(t0, t0 + SLICE)
        found = [x for x in (parse_market(r, now) for r in rows) if x]
        if not found:
            extra = await pm_api.markets_by("slug", expected_slugs(t0), closed=("true",))
            found = [x for x in (parse_market(r, now) for r in extra) if x]
            how = f"по дате конца — 0 из {len(rows)}, по слагам — {len(found)}"
        else:
            how = f"{len(found)} крипто Up/Down из {len(rows)} закрывшихся"
        lines.append(f"{'✅' if found else '⚠️'} Gamma: рынки за 15 мин — {how}")
    except Exception as exc:  # noqa: BLE001
        lines.append(f"⚠️ Gamma: {type(exc).__name__}: {exc}"[:200])
    if found:
        try:
            m = max(found, key=lambda x: (x["coin"] == "btc", x["end"]))
            rows, full = await pm_api.trades(conditions=[m["cid"]], max_pages=1)
            if rows:
                t = rows[0]
                lines.append(f"✅ Data API: {m['slug']} — {len(rows)}{'' if full else '+'} сделок, последняя: "
                             f"{t['side']} {t['outcome']} {t['size']:g} по {t['price']:.2f}, "
                             f"{datetime.fromtimestamp(t['ts'], timezone.utc).strftime('%H:%M:%S')} UTC")
            else:
                lines.append(f"⚠️ Data API: по {m['slug']} сделок не пришло")
        except Exception as exc:  # noqa: BLE001
            lines.append(f"⚠️ Data API: {type(exc).__name__}: {exc}"[:200])
    try:
        kl = await klines("btc", int(now) - 600, int(now))
        lines.append(f"{'✅' if kl else '⚠️'} Binance: минутных свечей BTC за 10 мин — {len(kl)}")
    except Exception as exc:  # noqa: BLE001
        lines.append(f"⚠️ Binance: {type(exc).__name__}: {exc}"[:200])
    return "\n".join(lines)


# ---------------------------------------------------------------- циклы ----

async def _step(name: str, fn, idle: float, busy: float = 0.0):
    while True:
        try:
            worked = await fn(time.time()) if rt.get("scan_on") else 0
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — один сбой не останавливает сканер
            state["last_error"] = f"{name}: {type(exc).__name__}: {exc}"[:200]
            state["last_error_ts"] = time.time()
            log.warning("🔎 %s: %s", name, exc)
            worked = 0
            await asyncio.sleep(10)
        await asyncio.sleep(busy if worked else idle)


async def discover_step(now: float) -> int:
    if now - state["last_pending"] >= 300:
        state["last_pending"] = now
        await recheck_pending(now)
    t0 = next_slice(now)
    if t0 is None:
        return 0
    await discover_slice(t0, now)
    return 1


async def process_step(now: float) -> int:
    return await process_batch(now, ("btc",) if "btc" in coins() else ())


async def process_step_rest(now: float) -> int:
    return await process_batch(now, tuple(c for c in coins() if c != "btc"))


SCORE_FAST_N = 300                  # пока догружается история — оценка, как только разобрано 300 рынков,
SCORE_FAST_SEC = 300                # но не чаще раза в 5 мин; потом — раз в SCORE_EVERY_MIN


async def score_step(now: float) -> int:
    age, since = now - state["last_score"], state["since_score"]
    if (not state["last_score"] or (since >= SCORE_FAST_N and age >= SCORE_FAST_SEC)
            or (since > 0 and age >= float(settings.SCORE_EVERY_MIN) * 60)):
        await run_score(now)
    return 0


async def profile_step(now: float) -> int:
    for w in profile_targets(now):
        queued = w in profile_queue
        watched = any(x["wallet"] == w for x in storage.wx_watch_list())
        try:
            await build_profile(w, now, keep_raw=queued or watched)
        finally:
            while w in profile_queue:
                profile_queue.remove(w)
        return 1
    return 0


async def watch_step(now: float) -> int:
    await watch_poll(now)
    return 0


async def report_step(now: float) -> int:
    every = float(settings.SCAN_REPORT_EVERY_H) * 3600
    if every <= 0 or not _notify:
        return 0
    last = float(storage.get_setting("wx_last_report") or 0)
    if not last:
        storage.set_setting("wx_last_report", now)
        return 0
    if now - last < every:
        return 0
    storage.set_setting("wx_last_report", now)
    await _notify(report_text(now))
    return 0


async def house_step(now: float) -> int:
    if now - state["last_house"] < 86400:
        return 0
    state["last_house"] = now
    storage.wx_prune(int(settings.SCAN_KEEP_DAYS), now)
    storage.prune(int(settings.KEEP_DAYS), now)          # старые журналы мейкера тоже чистим
    edge = now - int(settings.SCAN_KEEP_DAYS) * 86400
    for t0 in [t for t in _slices() if t < edge]:
        _slices().pop(t0, None)
    return 0


async def run_forever(notify=None) -> None:
    global _notify
    _notify = notify
    await asyncio.gather(
        _step("рынки", discover_step, idle=30),
        _step("сделки BTC", process_step, idle=15),
        _step("сделки", process_step_rest, idle=15),
        _step("оценка", score_step, idle=60),
        _step("паспорт", profile_step, idle=60, busy=1),
        _step("наблюдение", watch_step, idle=float(settings.WATCH_POLL_SEC)),
        _step("сводка", report_step, idle=60),
        _step("чистка", house_step, idle=3600),
    )
