"""
Живые матчи: стакан каждые несколько секунд + бумажные сделки по правилам-кандидатам (реальных ордеров нет).

Вход на бумаге — та же логика, что в анализе истории: середина цены стороны ≥ нижней границы N секунд подряд →
сигнал, если лучшая цена покупки (ask) ≤ верхней границы. «Исполнение» — по ask через задержку рынка
(secondsDelay у спорта) + своя реакция: если к тому моменту ask ушёл выше границы+1¢ — сделка «упущена».
Признаки (минимум в игре, цена до матча, рывок…) — те же функции, что в отчёте.

Правила F и G — отдельный сигнал «ранний рывок фаворита»: фаворит до матча 0.65–0.80 (последняя цена перед
началом по расписанию), в первые 30 мин середина его цены выросла на +0.10 (F) / +0.15 (G) → покупаем по ask
через ту же задержку. Своё состояние и своё исполнение — основному сигналу (A–E) не мешают и от него не зависят.
Если рывок случился, пока бот не видел матч (перезапуск), — вход пропускаем: момент упущен.
"""
from __future__ import annotations
import asyncio
import json
import logging
import time
from dataclasses import dataclass, field

from config import settings
from src import analysis as A
from src import classify, clob, dataapi, gamma, runtime_state, storage
from src.net import ApiError
from src.util import esc, money, now

log = logging.getLogger("esports.live")

RULES = [
    ("A", "все входы", lambda f: True),
    ("B", "ни разу ниже соперника", lambda f: f["min_live"] >= 0.5),
    ("C", "B + без рывка за 60 с", lambda f: f["min_live"] >= 0.5 and f["rise60"] < 0.15),
    ("D", "B + фаворит до матча ≥0.65", lambda f: f["min_live"] >= 0.5 and f["pre"] >= 0.65),
    ("E", "камбэк: был ниже 0.50", lambda f: f["min_live"] < 0.5),
]
RULE_NAMES = {code: name for code, name, _ in RULES}


def early_rules() -> list[tuple[str, str, float]]:
    """Правила раннего рывка: (код, название, рост цены фаворита). Пороги — из настроек."""
    w, lo, hi = settings.EARLY_WINDOW_MIN, settings.EARLY_PRE_LO, settings.EARLY_PRE_HI
    return [(code, f"рывок фаворита +{rise:.2f} за {w:g} мин (до матча {lo:.2f}–{hi:.2f})", rise)
            for code, rise in (("F", settings.EARLY_RISE_F), ("G", settings.EARLY_RISE_G))]


def early_codes() -> set:
    return {code for code, _, _ in early_rules()}


STATE: dict = {"discovery": 0.0, "polls": 0, "last_poll": 0.0, "errors": 0, "last_error": "", "signals": 0,
               "signals_early": 0}
TRACK: dict = {}
notify = None            # ставит main


@dataclass
class Tracked:
    cid: str
    mid: str
    event_id: str
    title: str
    game: str
    kind: str
    map_no: int | None
    start: int
    out0: str
    out1: str
    toks: list
    alts: list
    delay: int = 0
    fee_rate: float | None = None
    fee_exp: float | None = None
    T: list = field(default_factory=list)
    R: list = field(default_factory=list)
    U: list = field(default_factory=list)
    S: list = field(default_factory=list)
    inited: bool = False
    initing: bool = False
    st: list = field(default_factory=lambda: [None, None])
    smax: list = field(default_factory=lambda: [0.0, 0.0])
    prior: list = field(default_factory=lambda: [0, 0])
    checked: list = field(default_factory=lambda: [False, False])
    at_start: list = field(default_factory=lambda: [False, False])
    live_seen: bool = False
    signaled: bool = False
    pending: dict | None = None
    early: dict | None = None             # ранний рывок (F/G): {"s", "pre", "done": {коды}, "skip": причина}
    early_pending: list = field(default_factory=list)
    misses: int = 0
    last_book: dict = field(default_factory=dict)
    last_write: float = 0.0
    last_key: tuple = ()
    closed: bool = False
    checked_close: float = 0.0
    slug_ev: str = ""
    ev_game_id: str = ""            # id матча у события — по нему же приходит счёт из Sports WS
    ev_score: str = ""
    ev_period: str = ""
    decided: int | None = None      # исход рынка уже ясен (цена стороны ≥0.995) — какая сторона
    decided_since: float = 0.0
    finished: bool = False          # матч закончился (стакана нет / торги закрыты / счёт «ended») — ждём итога
    finished_at: float = 0.0
    finished_why: str = ""
    empty_polls: int = 0
    tried_alts: bool = False
    last_recheck: float = 0.0

    def label(self) -> str:
        part = "матч" if self.kind == "match" else (f"карта {self.map_no}" if self.map_no else "карта")
        return f"{self.game} · {part} · {self.title}"


def from_row(r: dict) -> Tracked:
    toks = [r["tok0"], r["tok1"]] if (r["tok0"] or r["tok1"]) else [r["alt0"], r["alt1"]]
    return Tracked(cid=r["cid"], mid=r["mid"], event_id=r["event_id"], title=r.get("title") or r["question"],
                   game=r["game"], kind=r["kind"], map_no=r["map_no"], start=int(r["start_ts"]), out0=r["out0"],
                   out1=r["out1"], toks=toks, alts=[r["alt0"], r["alt1"]], delay=r["delay"] or 0,
                   fee_rate=r["fee_rate"], fee_exp=r["fee_exp"], slug_ev=r.get("slug_ev") or "",
                   ev_game_id=r.get("ev_game_id") or "")


def mark_finished(m: Tracked, why: str, t: float | None = None) -> None:
    if not m.finished:
        m.finished, m.finished_at, m.finished_why = True, t or now(), why
        m.checked_close = 0.0                     # итог проверим при ближайшем проходе


# ---------------- поиск живых матчей ----------------
async def _on_open_event(ev: dict, source: str) -> None:
    """Открытое событие: в базу и в слежку — только рынки «матч/карта», которые идут или начнутся скоро.
    У уже отслеживаемых обновляем счёт и признаки конца матча (ended у события, acceptingOrders у рынка)."""
    t = now()
    kinds = runtime_state.kinds()
    er = None
    ev_ended = ev.get("ended") is True or str(ev.get("ended")).lower() == "true"
    for m in ev.get("markets") or []:
        if not isinstance(m, dict):
            continue
        mr = classify.market_row(ev, m)
        if mr is None or mr["kind"] not in kinds or mr["closed"] or not mr["start_ts"]:
            continue
        if not (t - settings.LIVE_LOOKBACK_H * 3600 <= mr["start_ts"] <= t + settings.LIVE_LEAD_MIN * 60):
            continue
        if mr["cid"] in TRACK:
            tm = TRACK[mr["cid"]]
            tm.ev_score, tm.ev_period = str(ev.get("score") or ""), str(ev.get("period") or "")
            tm.ev_game_id = tm.ev_game_id or str(ev.get("gameId") or "")
            if t > tm.start + 600:
                if ev_ended:
                    mark_finished(tm, "матч окончен")
                elif m.get("acceptingOrders") is False:
                    mark_finished(tm, "торги закрыты")
            continue
        if not runtime_state.games_ok(mr["game"]) or not (mr["tok0"] or mr["alt0"]):
            continue
        if er is None:
            er = classify.event_row(ev, source)
            storage.upsert_event(er)
        storage.upsert_market(mr, kinds)
        mr["title"] = er["title"]
        mr["slug_ev"] = er["slug"]
        mr["ev_game_id"] = er["game_id"]
        tm = from_row(mr)
        tm.ev_score, tm.ev_period = str(ev.get("score") or ""), str(ev.get("period") or "")
        if t > tm.start + 600:
            if ev_ended:
                mark_finished(tm, "матч окончен")
            elif m.get("acceptingOrders") is False:
                mark_finished(tm, "торги закрыты")
        TRACK[mr["cid"]] = tm


async def discovery_once() -> None:
    """Открытые матчи с началом в окне [сейчас − LOOKBACK_H; сейчас + LEAD_MIN]. Раз в 30 мин, если окно пустое,
    — полный проход по открытым событиям (на случай, если у событий не заполнено время начала)."""
    t = now()
    win = (t - settings.LIVE_LOOKBACK_H * 3600, t + settings.LIVE_LEAD_MIN * 60)
    stats = await gamma.discover(1, closed=False, on_event=_on_open_event, window=win, only_slug=True)
    if sum(stats.values()) == 0:
        stats = await gamma.discover(1, closed=False, on_event=_on_open_event, window=win)
    if sum(stats.values()) == 0 and t - STATE.get("full_scan", 0.0) > 1800:
        STATE["full_scan"] = t
        await gamma.discover(1, closed=False, on_event=_on_open_event, window=(None, None))
    STATE["discovery"] = now()


async def init_path(m: Tracked) -> None:
    """История сделок с начала торгов — чтобы минимум «в игре» и цена до матча были известны с самого старта.
    Точки стакана, записанные, пока грузилась история, дописываются после последней сделки."""
    try:
        trades, _ = await dataapi.fetch_trades(m.cid, max_pages=30)
        t, p, u, f = dataapi.trades_to_path(trades, m.cid)
        if t:
            T, R, U, S = A.prep(t, p, u, f)
            last = T[-1]
            for i in range(len(m.T)):
                if m.T[i] > last:
                    T.append(m.T[i])
                    R.append(m.R[i])
                    U.append(m.U[i])
                    S.append(m.S[i])
            m.T, m.R, m.U, m.S = T, R, U, S
    except ApiError as exc:
        STATE["last_error"] = f"история {m.cid[:10]}: {exc}"[:200]
    except Exception as exc:  # noqa: BLE001
        STATE["last_error"] = f"история {m.cid[:10]}: {type(exc).__name__}: {exc}"[:200]
    m.inited = True
    m.initing = False


# ---------------- стакан ----------------
def _eff(bk0: dict, bk1: dict) -> tuple:
    """Лучшие цены сторон с учётом зеркала: купить исход 0 = продать исход 1 (ask0 ≤ 1 − bid1)."""
    def g(bk, k):
        return bk.get(k) if bk else None
    a0, b0, a1, b1 = g(bk0, "ask"), g(bk0, "bid"), g(bk1, "ask"), g(bk1, "bid")
    ask0 = min([x for x in (a0, (1 - b1) if b1 is not None else None) if x is not None], default=None)
    bid0 = max([x for x in (b0, (1 - a1) if a1 is not None else None) if x is not None], default=None)
    ask1 = min([x for x in (a1, (1 - b0) if b0 is not None else None) if x is not None], default=None)
    bid1 = max([x for x in (b1, (1 - a0) if a0 is not None else None) if x is not None], default=None)
    return bid0, ask0, bid1, ask1


def on_book(m: Tracked, t: float, bk0: dict, bk1: dict) -> list:
    """Обработка снимка стакана: путь цены, сигнал, исполнение. Возвращает события для уведомлений."""
    events: list = []
    bid0, ask0, bid1, ask1 = _eff(bk0, bk1)
    dec = 0 if (bid0 is not None and bid0 >= 0.995) else (1 if (bid1 is not None and bid1 >= 0.995) else None)
    m.last_book = {"t": t, "bid0": bid0, "ask0": ask0, "bid1": bid1, "ask1": ask1, "decided": dec,
                   "bs0": (bk0 or {}).get("bid_sz"), "as0": (bk0 or {}).get("ask_sz"),
                   "bs1": (bk1 or {}).get("bid_sz"), "as1": (bk1 or {}).get("ask_sz")}
    if dec is None:
        m.decided = None
    elif m.decided != dec:
        m.decided, m.decided_since = dec, t
    elif t >= m.start + 600 and t - m.decided_since >= 180:
        mark_finished(m, "исход решён", t)            # 3 мин цена ≥0.995 — карта/матч сыгран, ждём итога
    if bid0 is None or ask0 is None or ask0 - bid0 > 0.10 or ask0 < bid0 - 0.02:
        return events
    mid0 = (bid0 + ask0) / 2.0
    ti = int(t)
    appended = False
    if not m.R or abs(m.R[-1] - mid0) > 1e-9:
        if m.T and ti < m.T[-1]:
            ti = m.T[-1]
        m.T.append(ti)
        m.R.append(mid0)
        m.U.append(0.0)
        m.S.append(0.0)
        appended = True
    if t < m.start or not m.inited:
        return events                             # до старта и пока не загружена история — только путь цены
    # исполнение отложенного сигнала
    if m.pending is not None and t >= m.pending["fill_at"]:
        events.append(_fill(m, t, ask0 if m.pending["s"] == 0 else ask1))
    # ранний рывок фаворита (F, G): своё исполнение и свой сигнал
    for pend in [p for p in m.early_pending if t >= p["fill_at"]]:
        m.early_pending.remove(pend)
        events.append(_fill_early(m, pend, t, ask0 if pend["s"] == 0 else ask1))
    if settings.EARLY_ON and runtime_state.get("paper_on"):
        _early_check(m, t, mid0, ask0, ask1, len(m.T) - (1 if appended else 0))
    if m.signaled or not runtime_state.get("paper_on"):
        return [e for e in events if e]
    lo, hi, D = float(runtime_state.get("band_lo")), float(runtime_state.get("band_hi")), int(
        runtime_state.get("confirm_sec"))
    if not m.live_seen:
        _init_state(m, lo)                      # первый снимок в игре: состояние «отрезков» — по истории сделок
        m.live_seen = True
    for s in (0, 1):
        q = mid0 if s == 0 else 1.0 - mid0
        ask = ask0 if s == 0 else ask1
        if q >= lo - A.EPS:
            if m.st[s] is None:
                m.st[s], m.smax[s], m.checked[s], m.at_start[s] = ti, q, False, False
            elif q > m.smax[s]:
                m.smax[s] = q
            if t >= m.st[s] + D:
                m.checked[s] = True
                if ask is not None and ask <= hi + A.EPS:
                    events.append(_signal(m, s, t, q, ask, hi))
                    break
        else:
            if m.st[s] is not None:
                m.prior[s] += 1
            m.st[s] = None
            m.checked[s] = False
    return [e for e in events if e]


def _init_state(m: Tracked, lo: float) -> None:
    """Как в анализе истории: с начала игры ищем текущий отрезок «цена стороны ≥ lo» и число неудачных до него."""
    from bisect import bisect_left
    i0 = bisect_left(m.T, m.start)
    for s in (0, 1):
        st, smax, prior, at_start = None, 0.0, 0, False
        if i0 > 0 and A._q(m.R, i0 - 1, s) >= lo - A.EPS:
            st, smax, at_start = m.start, A._q(m.R, i0 - 1, s), True
        for k in range(i0, len(m.T)):
            qk = A._q(m.R, k, s)
            if qk >= lo - A.EPS:
                if st is None:
                    st, smax, at_start = m.T[k], qk, False
                elif qk > smax:
                    smax = qk
            else:
                if st is not None:
                    prior += 1
                st = None
        m.st[s], m.smax[s], m.prior[s], m.at_start[s], m.checked[s] = st, smax, prior, at_start, False


def _signal(m: Tracked, s: int, t: float, q: float, ask: float, hi: float) -> dict | None:
    ent = {"te": int(t), "price": q, "s": s, "st": m.st[s], "prior": m.prior[s], "smax": m.smax[s],
           "at_start": m.at_start[s]}
    feats = A.features(m.T, m.R, m.U, m.S, m.start, ent, hi)
    rules = [code for code, _, pred in RULES if pred(feats)]
    m.signaled = True
    STATE["signals"] += 1
    if not rules:
        return None
    delay = max(float(m.delay or 0), 0.0) + settings.PAPER_MIN_DELAY_SEC
    m.pending = {"s": s, "t_signal": t, "sig_ask": ask, "fill_at": t + delay, "rules": rules, "feats": feats}
    team = m.out0 if s == 0 else m.out1
    for code in rules:
        storage.ex("INSERT OR IGNORE INTO paper(rule,cid,side,team,title,game,kind,t_signal,sig_price,stake,status,"
                   "feats,note) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                   (code, m.cid, s, team, m.title, m.game, m.kind, t, ask, float(runtime_state.get("stake")),
                    "pending", json.dumps(feats), f"задержка {delay:.0f} с"))
    return None


def _fill(m: Tracked, t: float, ask: float | None) -> dict | None:
    pend, m.pending = m.pending, None
    return _fill_rows(m, pend, t, ask, float(runtime_state.get("band_hi")) + 0.01)


def _fill_rows(m: Tracked, pend: dict, t: float, ask: float | None, cap: float) -> dict | None:
    """Исполнение отложенного сигнала по ask: трогаем только строки бумаги правил этого сигнала
    (основной сигнал и ранний рывок у одного рынка могут ждать исполнения одновременно)."""
    s = pend["s"]
    team = m.out0 if s == 0 else m.out1
    codes = list(pend["rules"])
    early = bool(pend.get("early"))
    ph = ",".join("?" * len(codes))
    rows = storage.q(f"SELECT id, rule, stake FROM paper WHERE cid=? AND status='pending' AND rule IN ({ph})",
                     (m.cid, *codes))
    if not rows:
        return None                                   # нечего исполнять (строки уже закрыты) — без уведомления
    if ask is None or ask > cap + A.EPS:
        for r in rows:
            storage.ex("UPDATE paper SET status='missed', t_fill=?, price=?, note=? WHERE id=?",
                       (t, ask, f"ask ушёл {ask if ask is not None else '—'}", r["id"]))
        return {"kind": "missed", "m": m, "team": team, "ask": ask, "rules": codes, "early": early}
    rate = m.fee_rate if m.fee_rate not in (None, 0) else settings.FEE_RATE
    P, c = A.cost(ask, 0.0, rate, m.fee_exp)
    for r in rows:
        shares = r["stake"] / c
        storage.ex("UPDATE paper SET status='open', t_fill=?, price=?, shares=?, fee=? WHERE id=?",
                   (t, P, shares, shares * (c - P), r["id"]))
    return {"kind": "fill", "m": m, "team": team, "price": P, "rules": codes, "feats": pend["feats"],
            "early": early}


# ---------------- ранний рывок фаворита (F, G) ----------------
def _early_init(m: Tracked, hist_n: int) -> dict:
    """Первый снимок в игре: сторона фаворита и его цена до матча — как в отчёте (A.early_pre). Рывки, которые уже
    были в пути до этого снимка (бот видит матч не с начала), отмечаем как упущенные — входа по ним не будет."""
    e = {"s": None, "pre": None, "done": set(), "skip": ""}
    m.early = e
    if not A.early_kind_ok(m.kind, m.map_no):
        e["skip"] = "не матч и не 1-я карта"
        return e
    ep = A.early_pre(m.T, m.R, m.start)
    if ep is None:
        e["skip"] = "нет цены до матча"
        return e
    s, pre, i0 = ep
    e["s"], e["pre"] = s, pre
    if not (settings.EARLY_PRE_LO - A.EPS <= pre < settings.EARLY_PRE_HI - A.EPS):
        e["skip"] = f"фаворит до матча {pre:.2f} — вне коридора"
        return e
    win = settings.EARLY_WINDOW_MIN * 60
    for code, _, rise in early_rules():
        thr = A.early_thr(pre, rise)
        for k in range(i0, min(hist_n, len(m.T))):
            if m.T[k] - m.start > win:
                break
            if A._q(m.R, k, s) >= thr - A.EPS:
                e["done"].add(code)
                break
    return e


def _early_check(m: Tracked, t: float, mid0: float, ask0, ask1, hist_n: int) -> None:
    """Сигнал — когда середина цены фаворита не ниже порога на двух снимках подряд (одиночный всплеск тонкого
    стакана не в счёт; в отчёте то же даёт скользящая медиана из 3 сделок)."""
    e = m.early if m.early is not None else _early_init(m, hist_n)
    if e["skip"] or t > m.start + settings.EARLY_WINDOW_MIN * 60:
        return
    s, pre = e["s"], e["pre"]
    q = mid0 if s == 0 else 1.0 - mid0
    prev, e["prev_q"] = e.get("prev_q"), q
    if prev is None:
        return
    hit = [code for code, _, rise in early_rules()
           if code not in e["done"] and min(q, prev) >= A.early_thr(pre, rise) - A.EPS]
    if not hit:
        return
    e["done"].update(hit)
    _signal_early(m, s, t, q, ask0 if s == 0 else ask1, hit, pre)


def _signal_early(m: Tracked, s: int, t: float, q: float, ask, codes: list, pre: float) -> None:
    ph = ",".join("?" * len(codes))
    have = {r["rule"] for r in storage.q(f"SELECT rule FROM paper WHERE cid=? AND rule IN ({ph})", (m.cid, *codes))}
    codes = [c for c in codes if c not in have]          # после перезапуска бота: вход по рынку уже записан
    if not codes:
        return
    ent = {"te": int(t), "price": q, "s": s, "st": int(t), "prior": 0, "smax": q, "at_start": False}
    feats = A.features(m.T, m.R, m.U, m.S, m.start, ent, settings.EARLY_MAX_ASK)
    feats["pre"] = round(pre, 4)
    feats["rise"] = round(q - pre, 4)
    feats["early"] = 1
    STATE["signals_early"] = STATE.get("signals_early", 0) + 1
    delay = max(float(m.delay or 0), 0.0) + settings.PAPER_MIN_DELAY_SEC
    m.early_pending.append({"s": s, "t_signal": t, "sig_ask": ask, "fill_at": t + delay, "rules": list(codes),
                            "feats": feats, "early": True})
    team = m.out0 if s == 0 else m.out1
    for code in codes:
        storage.ex("INSERT OR IGNORE INTO paper(rule,cid,side,team,title,game,kind,t_signal,sig_price,stake,status,"
                   "feats,note) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                   (code, m.cid, s, team, m.title, m.game, m.kind, t, ask, float(runtime_state.get("stake")),
                    "pending", json.dumps(feats), f"рывок, задержка {delay:.0f} с"))


def _fill_early(m: Tracked, pend: dict, t: float, ask) -> dict | None:
    return _fill_rows(m, pend, t, ask, settings.EARLY_MAX_ASK)


def snapshot_row(m: Tracked, t: float, bk0: dict, bk1: dict) -> tuple | None:
    key = (bk0.get("bid") if bk0 else None, bk0.get("ask") if bk0 else None,
           bk1.get("bid") if bk1 else None, bk1.get("ask") if bk1 else None)
    if key == m.last_key and t - m.last_write < 60:
        return None
    if t - m.last_write < 2 and key != m.last_key and m.last_write:
        return None
    m.last_key, m.last_write = key, t
    g = (lambda bk, k: bk.get(k) if bk else None)
    return (m.cid, round(t, 2), g(bk0, "bid"), g(bk0, "ask"), g(bk0, "bid_sz"), g(bk0, "ask_sz"),
            g(bk1, "bid"), g(bk1, "ask"), g(bk1, "bid_sz"), g(bk1, "ask_sz"), g(bk0, "last"))


def ws_row(m: Tracked) -> dict | None:
    """Последний счёт матча из Sports WS: у киберспорта в сообщениях нет slug — связываем по gameId события."""
    from src import sports_ws
    for key in (m.ev_game_id, m.slug_ev):
        if key and key in sports_ws.LAST:
            return sports_ws.LAST[key]
    return None


def _ws_ended(m: Tracked) -> bool:
    row = ws_row(m)
    return bool(row and row.get("ended"))


async def poll_once() -> list:
    t = now()
    for m in TRACK.values():
        if not m.finished and t > m.start + 600 and _ws_ended(m):
            mark_finished(m, "матч окончен (счёт)")
    active = []
    for m in TRACK.values():
        if m.closed or t < m.start - 600:
            continue
        if m.finished:
            if t - m.last_recheck < 300:
                continue
            m.last_recheck = t                    # раз в 5 мин: вдруг стакан вернулся
        active.append(m)
    if not active:
        return []
    for m in active:
        if t >= m.start and not m.inited and not m.initing:
            m.initing = True
            asyncio.create_task(init_path(m))          # история грузится в фоне, стакан опрашиваем дальше
    toks: list = []
    for m in active:
        toks += [x for x in m.toks if x]
    books = await clob.books(toks)
    t = now()
    rows, events = [], []
    for m in active:
        bk0, bk1 = books.get(m.toks[0]), books.get(m.toks[1])
        if clob.is_empty(bk0) and clob.is_empty(bk1):
            m.misses += 1
            m.empty_polls += 1
            m.last_book = {"t": t, "empty": True}
            if m.misses >= 3 and any(m.alts) and m.toks != m.alts and not m.tried_alts:
                m.toks, m.misses, m.tried_alts = list(m.alts), 0, True   # v2-рынок: токены стакана в positionIds
            elif t >= m.start + 1200 and m.empty_polls >= 20:
                mark_finished(m, "стакан пуст")              # ~1 мин без единой заявки через 20+ мин после старта
            continue
        m.misses = m.empty_polls = 0
        if m.finished and m.finished_why == "стакан пуст":
            m.finished = False                                  # стакан вернулся — следим дальше
        r = snapshot_row(m, t, bk0, bk1)
        if r:
            rows.append(r)
        events += on_book(m, t, bk0 or {}, bk1 or {})
    storage.add_books(rows)
    STATE["polls"] += 1
    STATE["last_poll"] = t
    return events


# ---------------- закрытие и расчёт бумаги ----------------
async def settle_once() -> list:
    t = now()
    out = []
    for m in list(TRACK.values()):
        has_open = storage.q1("SELECT COUNT(*) n FROM paper WHERE cid=? AND status IN ('open','pending')",
                              (m.cid,))["n"]
        every = 60 if (has_open or m.finished) else 300
        if t < m.start + 20 * 60 or t - m.checked_close < every:
            continue
        m.checked_close = t
        try:
            mk = await gamma.get_market(m.mid) if m.mid else None
        except ApiError as exc:
            STATE["last_error"] = f"рынок {m.mid}: {exc}"[:200]
            continue
        if not mk:
            continue
        p0, p1 = classify.payouts(mk)
        if p0 is None:
            if t > m.start + settings.LIVE_LOOKBACK_H * 3600 + 6 * 3600 and not has_open:
                TRACK.pop(m.cid, None)                  # слишком долго не закрывается — перестаём следить
            continue
        ev = {"id": m.event_id, "slug": "", "title": m.title}
        mr = classify.market_row(ev, mk, m.game)
        if mr:
            storage.upsert_market(mr, runtime_state.kinds())
        m.closed = True
        TRACK.pop(m.cid, None)
        res = settle_paper(m.cid, p0, p1)
        if res:
            out.append({"kind": "settle", "m": m, "rows": res})
    return out


async def settle_orphans() -> list:
    """Открытые бумажные сделки рынков, за которыми уже не следим (например, бот перезапускался), — досчитываем."""
    out = []
    rows = storage.q("SELECT DISTINCT p.cid, m.mid, m.game, m.kind, m.map_no, m.event_id, p.title FROM paper p "
                     "LEFT JOIN markets m ON m.cid=p.cid WHERE p.status IN ('open','pending')")
    for r in rows:
        if r["cid"] in TRACK or not r["mid"]:
            continue
        try:
            mk = await gamma.get_market(r["mid"])
        except ApiError:
            continue
        if not mk:
            continue
        p0, p1 = classify.payouts(mk)
        if p0 is None:
            continue
        mr = classify.market_row({"id": r["event_id"], "slug": "", "title": r["title"]}, mk, r["game"])
        if mr:
            storage.upsert_market(mr, runtime_state.kinds())
        res = settle_paper(r["cid"], p0, p1)
        if res:
            m = Tracked(cid=r["cid"], mid=r["mid"], event_id=r["event_id"] or "", title=r["title"] or "",
                        game=r["game"] or "", kind=r["kind"] or "", map_no=r["map_no"], start=0, out0="", out1="",
                        toks=["", ""], alts=["", ""])
            out.append({"kind": "settle", "m": m, "rows": res})
    return out


def settle_paper(cid: str, p0: float, p1: float) -> list:
    rows = storage.q("SELECT * FROM paper WHERE cid=? AND status IN ('open','pending')", (cid,))
    done = []
    for r in rows:
        pay = p0 if r["side"] == 0 else p1
        if r["status"] == "pending":
            storage.ex("UPDATE paper SET status='missed', note='не исполнилась до конца', settled_ts=? WHERE id=?",
                       (now(), r["id"]))
            continue
        pnl = (r["shares"] or 0.0) * pay - (r["stake"] or 0.0)
        st = "won" if pay >= 0.999 else ("lost" if pay <= 0.001 else "void")
        storage.ex("UPDATE paper SET status=?, payout=?, pnl=?, settled_ts=? WHERE id=?",
                   (st, pay, pnl, now(), r["id"]))
        done.append({"rule": r["rule"], "status": st, "pnl": pnl, "team": r["team"], "price": r["price"]})
    return done


# ---------------- статистика бумаги ----------------
def paper_stats(since: float = 0.0) -> list[dict]:
    out = []
    for code, name, _ in RULES + early_rules():
        rows = storage.q("SELECT * FROM paper WHERE rule=? AND t_signal>=?", (code, since))
        won = [r for r in rows if r["status"] == "won"]
        lost = [r for r in rows if r["status"] == "lost"]
        void = [r for r in rows if r["status"] == "void"]
        done = won + lost + void
        out.append({
            "rule": code, "name": name, "n": len(rows), "won": len(won), "lost": len(lost), "void": len(void),
            "open": sum(1 for r in rows if r["status"] in ("open", "pending")),
            "missed": sum(1 for r in rows if r["status"] == "missed"),
            "pnl": sum(r["pnl"] or 0.0 for r in done),
            "stake": sum(r["stake"] or 0.0 for r in done),
            "avg_price": (sum(r["price"] or 0.0 for r in done) / len(done)) if done else None,
        })
    return out


def event_text(e: dict) -> str:
    m = e["m"]
    rules = ",".join(e.get("rules") or [])
    if e["kind"] == "fill" and e.get("early"):
        f = e["feats"]
        return (f"🧪 Бумага [{rules}] {esc(m.label())}\n"
                f"Рывок фаворита: купили бы <b>{esc(e['team'])}</b> по {e['price']:.3f}. Цена до матча "
                f"{f['pre']:.2f}, рост {f['rise']:+.2f}, идёт {f['mins']:.0f} мин.")
    if e["kind"] == "fill":
        f = e["feats"]
        return (f"🧪 Бумага [{rules}] {esc(m.label())}\n"
                f"Купили бы <b>{esc(e['team'])}</b> по {e['price']:.3f}. До матча {f['pre']:.2f}, минимум в игре "
                f"{f['min_live']:.2f}, за 60 с {f['rise60']:+.2f}, идёт {f['mins']:.0f} мин.")
    if e["kind"] == "missed":
        ask = f"{e['ask']:.3f}" if e["ask"] is not None else "—"
        return f"⏭ Бумага [{rules}] {esc(m.label())}: не успели — цена {esc(e['team'])} уже {ask}."
    if e["kind"] == "settle":
        rows = e["rows"]
        if not rows:
            return ""
        groups: dict = {}                       # разные входы одного рынка (A–E и F/G) — отдельными строками
        for r in rows:
            groups.setdefault((r["team"], round(r["price"] or 0.0, 4), r["status"]), []).append(r)
        lines = []
        for (team, price, st), rs in groups.items():
            mark = "✅" if st == "won" else ("❌" if st == "lost" else "↩️")
            codes = ",".join(r["rule"] for r in rs)
            lines.append(f"{mark} Итог [{codes}] {esc(m.label())}: {esc(team)} по {price:.3f} → "
                         f"{money(rs[0]['pnl'])} на ставку.")
        return "\n".join(lines)
    return ""


async def _emit(events: list) -> None:
    if not events or notify is None or not runtime_state.get("paper_notify"):
        return
    for e in events:
        txt = event_text(e)
        if txt:
            try:
                await notify(txt)
            except Exception:  # noqa: BLE001
                pass


def _err(exc: Exception) -> None:
    STATE["errors"] += 1
    STATE["last_error"] = f"{type(exc).__name__}: {exc}"[:200]
    log.warning("live: %s", exc)


async def _discovery_loop() -> None:
    """Поиск живых матчей — отдельно от опроса стакана, чтобы долгий проход по событиям не делал пауз в стакане."""
    while True:
        try:
            await discovery_once()
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            _err(exc)
        await asyncio.sleep(settings.LIVE_DISCOVERY_SEC)


async def _settle_loop() -> None:
    last_prune = time.time()
    last_orphans = 0.0
    while True:
        try:
            await _emit(await settle_once())
            if time.time() - last_orphans > 600:
                last_orphans = time.time()
                await _emit(await settle_orphans())
            if time.time() - last_prune > 6 * 3600:
                last_prune = time.time()
                storage.prune(settings.BOOKS_KEEP_DAYS)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            _err(exc)
        await asyncio.sleep(30)


async def _poll_loop() -> None:
    while True:
        try:
            await _emit(await poll_once())
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            _err(exc)
            await asyncio.sleep(5)
        await asyncio.sleep(settings.BOOK_POLL_SEC)


async def run_forever() -> None:
    if not settings.LIVE_ON:
        return
    await asyncio.gather(_discovery_loop(), _poll_loop(), _settle_loop())
