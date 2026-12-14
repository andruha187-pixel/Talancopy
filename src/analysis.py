"""
Проверка гипотез на истории: «купить фаворита, когда в игре его цена дошла до коридора 0.90–0.98».

Как считаем вход (без заглядывания в будущее):
  • путь цены — сделки рынка; в одной секунде берём медиану, затем скользящую медиану из 3 точек (одиночные
    «выбросы» тонкого стакана не дают ложных касаний);
  • только после начала матча (gameStartTime) и до момента, когда исход уже решён (цена ≥0.99 до самого конца
    или время окончания матча);
  • сторона, чья цена ≥ нижней границы N секунд подряд (подтверждение), покупается по цене на этот момент,
    если она ≤ верхней границы; если дороже — ждём, пока вернётся в коридор (не опускаясь ниже нижней границы);
  • платим цену + запас (спред/проскальзывание) + комиссию тейкера rate·p·(1−p) за акцию;
  • один вход на рынок.
Признаки для гипотез считаются только по данным до момента входа.

Отдельно — «ранний рывок фаворита» (правила F и G): фаворит до матча 0.65–0.80, в первые 30 мин его цена
выросла на +0.10 (F) / +0.15 (G) → покупаем по этой цене + запас + комиссия и держим до конца.
Та же функция порога (early_thr) и цены до матча (early_pre) используется на бумаге в живых матчах.
"""
from __future__ import annotations
import math
from bisect import bisect_left, bisect_right
from dataclasses import dataclass, field

EPS = 1e-9
D_LIST = (0, 10, 30, 60, 120, 300)
LO_LIST = (0.80, 0.85, 0.90, 0.93, 0.95)
STOP_LEVELS = (0.85, 0.80, 0.70, 0.60, 0.50)


@dataclass
class Params:
    lo: float = 0.90
    hi: float = 0.98
    D: int = 30
    slip: float = 0.01
    fee_rate: float = 0.05
    settle: float = 0.99
    stake: float = 100.0
    early_lo: float = 0.65               # ранний рывок (F/G): фаворит до матча от…
    early_hi: float = 0.80               # …и ниже этого
    early_win: int = 1800                # рывок — в первые N секунд от начала по расписанию
    early_rises: tuple = (("F", 0.10), ("G", 0.15))


# ---------------- путь цены ----------------
def prep(t: list, p: list, u: list, f: list) -> tuple[list, list, list, list]:
    """Сделки → (T, R, U, S): секунды, «устойчивая» цена исхода 0, объём $, знаковый объём $ (+ — покупали исход 0).
    Соседние точки с одинаковой ценой склеиваются (время — первой, объёмы суммируются)."""
    n = len(t)
    T1, P1, U1, S1 = [], [], [], []
    i = 0
    while i < n:
        ts = t[i]
        j = i + 1
        while j < n and t[j] == ts:
            j += 1
        if j - i == 1:
            price, usd, sg = p[i], u[i], u[i] * f[i]
        else:
            seg = sorted(p[i:j])
            m = j - i
            price = seg[m // 2] if m % 2 else (seg[m // 2 - 1] + seg[m // 2]) / 2.0
            usd = sum(u[i:j])
            sg = sum(u[k] * f[k] for k in range(i, j))
        T1.append(ts)
        P1.append(price)
        U1.append(usd)
        S1.append(sg)
        i = j
    R1 = P1[:]
    for k in range(2, len(P1)):
        a, b, c = P1[k - 2], P1[k - 1], P1[k]
        R1[k] = a + b + c - max(a, b, c) - min(a, b, c)
    T, R, U, S = [], [], [], []
    for k in range(len(T1)):
        if R and abs(R1[k] - R[-1]) < EPS:
            U[-1] += U1[k]
            S[-1] += S1[k]
            continue
        T.append(T1[k])
        R.append(R1[k])
        U.append(U1[k])
        S.append(S1[k])
    return T, R, U, S


def settle_cap(T: list, R: list, thr: float = 0.99) -> int:
    """Момент, с которого цена до самого конца ≥thr у одной из сторон (исход решён). Нет такого — после последней сделки."""
    k = len(T)
    while k > 0 and max(R[k - 1], 1.0 - R[k - 1]) >= thr - EPS:
        k -= 1
    if k == len(T):
        return (T[-1] + 1) if T else 0
    return T[k]


def runs_for(R: list, lo: float) -> list[tuple[int, int, int]]:
    """Отрезки подряд идущих точек, где цена стороны ≥ lo: [(начало, конец, сторона)] по порядку."""
    out = []
    lo0 = lo - EPS
    lo1 = 1.0 - lo + EPS
    for s, idx in ((0, [i for i, x in enumerate(R) if x >= lo0]), (1, [i for i, x in enumerate(R) if x <= lo1])):
        if not idx:
            continue
        a = prev = idx[0]
        for i in idx[1:]:
            if i != prev + 1:
                out.append((a, prev, s))
                a = i
            prev = i
        out.append((a, prev, s))
    out.sort()
    return out


def _q(R: list, i: int, s: int) -> float:
    return R[i] if s == 0 else 1.0 - R[i]


def find_entry(T: list, R: list, runs: list, start: int, cap: int, lo: float, hi: float, D: int) -> dict | None:
    """Первый вход по правилу (см. описание модуля). Возвращает {te, price, s, st, idx, prior, smax, pending, at_start}."""
    n = len(T)
    if n == 0:
        return None
    i0 = bisect_left(T, start)
    prior = [0, 0]
    hi_e = hi + EPS
    for a, b, s in runs:
        if b < i0 - 1:
            continue
        pre_case = a < i0          # отрезок начался ещё до старта (цена уже в коридоре)
        st = start if pre_case else T[a]
        if st >= cap:
            return None
        first = max(a, i0 - 1) if pre_case else a
        if not pre_case and D == 0:
            for j in range(a, b + 1):
                if T[j] >= cap:
                    return None
                if _q(R, j, s) <= hi_e:
                    return _entry(R, T[j], _q(R, j, s), s, st, j, prior[s], first, False, pre_case)
            prior[s] += 1
            continue
        tc = st + D
        kmin = i0 if pre_case else a + 1
        kmax = min(b + 1, n - 1)
        if kmin > kmax:
            prior[s] += 1
            continue
        k = bisect_left(T, tc, kmin, kmax + 1)
        if k > kmax:
            prior[s] += 1               # подтверждения не дождались — цена ушла ниже коридора (или данные кончились)
            continue
        if tc >= cap:
            return None
        last = _q(R, k - 1, s)
        if last <= hi_e:
            return _entry(R, tc, last, s, st, k - 1, prior[s], first, True, pre_case)
        for j in range(k, b + 1):
            if T[j] >= cap:
                return None
            qj = _q(R, j, s)
            if qj <= hi_e:
                return _entry(R, T[j], qj, s, st, j, prior[s], first, False, pre_case)
        prior[s] += 1
    return None


def _entry(R, te, price, s, st, idx, prior, first, pending, pre_case) -> dict:
    smax = max(_q(R, j, s) for j in range(first, idx + 1)) if idx >= first else price
    return {"te": int(te), "price": price, "s": s, "st": st, "idx": idx, "prior": prior, "smax": smax,
            "pending": pending, "at_start": pre_case}


def q_at(T: list, R: list, x: float, s: int, default: float) -> float:
    k = bisect_right(T, x) - 1
    return _q(R, k, s) if k >= 0 else default


def features(T: list, R: list, U: list, S: list, start: int, ent: dict, hi: float) -> dict:
    """Признаки на момент входа (только прошлое)."""
    s, te, price = ent["s"], ent["te"], ent["price"]
    n = len(T)
    i0 = bisect_left(T, start)
    ie = bisect_right(T, te)
    if i0 > 0:
        pre = _q(R, i0 - 1, s)
    elif i0 < n:
        pre = _q(R, i0, s)
    else:
        pre = price
    mn, mx = pre if i0 > 0 else price, pre if i0 > 0 else price
    cross = 0
    side_prev = pre >= 0.5
    below = 0.0
    prev_t, prev_q = start, pre
    vol = 0.0
    for k in range(i0, ie):
        qk = _q(R, k, s)
        if qk < mn:
            mn = qk
        if qk > mx:
            mx = qk
        sd = qk >= 0.5
        if sd != side_prev:
            cross += 1
            side_prev = sd
        if prev_q < 0.5:
            below += max(0.0, T[k] - prev_t)
        prev_t, prev_q = T[k], qk
        vol += U[k]
    if prev_q < 0.5:
        below += max(0.0, te - prev_t)
    if i0 == 0 and ie == 0:
        mn = mx = price
    w0 = bisect_right(T, te - 300)
    fl_u = sum(U[w0:ie])
    fl_s = sum(S[w0:ie]) * (1 if s == 0 else -1)
    pts = [q_at(T, R, te - 60 * m, s, pre) for m in range(10, -1, -1)]
    diffs = [pts[m + 1] - pts[m] for m in range(10)]
    mean = sum(diffs) / 10.0
    vol10 = math.sqrt(sum((d - mean) ** 2 for d in diffs) / 10.0)
    return {
        "pre": round(pre, 4),
        "min_live": round(mn, 4),
        "max_live": round(mx, 4),
        "below_sec": int(below),
        "n_cross": cross,
        "rise60": round(price - q_at(T, R, te - 60, s, pre), 4),
        "rise300": round(price - q_at(T, R, te - 300, s, pre), 4),
        "mins": round((te - start) / 60.0, 1),
        "age": int(te - ent["st"]),
        "prior": ent["prior"],
        "from_above": 1 if ent["smax"] > hi + EPS else 0,
        "at_start": 1 if ent["at_start"] else 0,
        "vol_live": round(vol, 2),
        "flow5": round(fl_s / fl_u, 3) if fl_u > 0 else 0.0,
        "vol10": round(vol10, 4),
    }


def cost(price: float, slip: float, rate: float, expo: float | None = None) -> tuple[float, float]:
    """(цена с запасом P, стоимость акции с комиссией) — стоимость = точка безубыточности (вероятность)."""
    P = min(0.999, price + slip)
    base = P * (1.0 - P)
    fee = rate * (base ** expo if expo not in (None, 0) and expo != 1 else base)
    return P, P + fee


# ---------------- ранний рывок фаворита (правила F, G) ----------------
EARLY_CAP = 0.97                 # порог рывка не выше этого (фаворит 0.80+ всё равно вне коридора)
EARLY_PRE_AGE = 6 * 3600         # цена до матча — не старше 6 ч до начала


def early_kind_ok(kind: str, map_no) -> bool:
    """Только «матч целиком» и 1-я карта: у 2-й и дальше карт начало по расписанию — это начало всего матча."""
    return kind == "match" or (kind == "map" and map_no in (1, None))


def early_pre(T: list, R: list, start: int) -> tuple | None:
    """(сторона фаворита, его цена до матча, индекс первой точки после начала) — по последней точке пути до начала.
    None — если до начала точек нет или последняя старше 6 ч."""
    i0 = bisect_left(T, start)
    if i0 == 0 or start - T[i0 - 1] > EARLY_PRE_AGE:
        return None
    p0 = R[i0 - 1]
    s = 0 if p0 >= 0.5 else 1
    return s, (p0 if s == 0 else 1.0 - p0), i0


def early_thr(pre: float, rise: float) -> float:
    return min(pre + rise, EARLY_CAP)


def early_entries(row, T: list, R: list, start: int, prm: Params) -> list[dict]:
    """Входы правил F/G на истории: первая точка в окне, где цена фаворита ≥ порога. Рынки, где в первый час после
    начала меньше 5 сделок, пропускаем — по ним рывок не виден (так же считали в разборе архива)."""
    if not early_kind_ok(row["kind"], row["map_no"]):
        return []
    ep = early_pre(T, R, start)
    if ep is None:
        return []
    s, pre, i0 = ep
    if not (prm.early_lo - EPS <= pre < prm.early_hi - EPS):
        return []
    if bisect_right(T, start + 3600) - i0 < 5:
        return []
    pay = row["pay0"] if s == 0 else row["pay1"]
    out = []
    for code, rise in prm.early_rises:
        thr = early_thr(pre, rise)
        for k in range(i0, len(T)):
            if T[k] - start > prm.early_win:
                break
            q = _q(R, k, s)
            if q >= thr - EPS:
                P, c = cost(q, prm.slip, prm.fee_rate)
                out.append({"rule": code, "cid": row["cid"], "title": row["ev_title"] or row["question"],
                            "game": row["game"], "kind": row["kind"], "map_no": row["map_no"],
                            "team": row["out0"] if s == 0 else row["out1"], "side": s, "start": start, "te": T[k],
                            "mins": round((T[k] - start) / 60.0, 1), "pre": round(pre, 4), "rise": rise,
                            "price": round(q, 4), "P": round(P, 4), "cost": round(c, 5), "pay": pay,
                            "win": 1 if pay >= 0.999 else 0, "pnl": round((pay / c - 1.0) if c > 0 else 0.0, 5)})
                break
    return out


class Acc:
    """Итоги варианта правила без хранения самих входов (экономим память: вариантов ~10, рынков — десятки тысяч)."""
    __slots__ = ("n", "w", "l", "sp", "sc", "spnl", "fill")

    def __init__(self):
        self.n = self.w = self.l = self.fill = 0
        self.sp = self.sc = self.spnl = 0.0

    def add(self, r: dict) -> None:
        self.n += 1
        self.w += 1 if r["pay"] >= 0.999 else 0
        self.l += 1 if r["pay"] <= 0.001 else 0
        self.sp += r["P"]
        self.sc += r["cost"]
        self.spnl += r["pnl"]
        self.fill += r.get("fill_ok", 0)

    def summary(self, stake: float) -> dict:
        dec = self.w + self.l
        lo95, hi95 = wilson(self.w, dec)
        n = self.n
        return {"n": n, "w": self.w, "l": self.l, "void": n - dec, "win": (self.w / dec) if dec else None,
                "price": self.sp / n if n else None, "be": self.sc / n if n else None,
                "ev": self.spnl / n if n else None, "usd": self.spnl * stake, "lo95": lo95, "hi95": hi95,
                "fill": self.fill}


@dataclass
class Result:
    params: Params
    entries: list = field(default_factory=list)     # входы основного правила — со всеми признаками
    acc: dict = field(default_factory=dict)         # (lo, D) → Acc — итоги вариантов (задержка, порог)
    markets: list = field(default_factory=list)     # сводка по рынкам
    early: list = field(default_factory=list)       # входы правил F/G (ранний рывок фаворита)
    skipped: dict = field(default_factory=dict)
    n_markets: int = 0

    @property
    def key(self) -> tuple:
        return (self.params.lo, self.params.D)

    def main(self) -> list:
        return self.entries

    def summary(self, key: tuple) -> dict | None:
        if key == self.key:
            return summarize(self.entries, self.params.stake)
        a = self.acc.get(key)
        return a.summary(self.params.stake) if a is not None else None


def _get(row, key: str):
    """Поле строки рынка, которого может не быть (старая база / тестовые словари)."""
    try:
        return row[key]
    except (KeyError, IndexError):
        return None


def market_record(row, T, R, U, start, cap, truncated) -> dict:
    i0 = bisect_left(T, start)
    pre0 = R[i0 - 1] if i0 > 0 else (R[0] if R else None)
    return {
        "cid": row["cid"], "title": row["ev_title"] or row["question"], "game": row["game"], "kind": row["kind"],
        "map_no": row["map_no"], "bo": row["bo"], "league": row["league"] or "", "tier": _get(row, "tier"),
        "start": start, "cap": cap,
        "n": len(T), "pre0": round(pre0, 4) if pre0 is not None else None, "pay0": row["pay0"],
        "volume_usd": round(sum(U), 2), "truncated": int(truncated),
        "out0": row["out0"], "out1": row["out1"],
    }


def _fill_ok(T: list, R: list, ent: dict, hi: float) -> int:
    """Покупка подтверждена: вход по сделке, или за 60 с после входа была сделка не дороже верхней границы."""
    if not ent["pending"]:
        return 1
    for k in range(ent["idx"] + 1, len(T)):
        if T[k] > ent["te"] + 60:
            break
        if _q(R, k, ent["s"]) <= hi + EPS:
            return 1
    return 0


def compact_record(row, ent: dict, prm: Params, T: list, R: list) -> dict:
    """Вход варианта правила — только то, что нужно для итогов."""
    pay = row["pay0"] if ent["s"] == 0 else row["pay1"]
    P, c = cost(ent["price"], prm.slip, prm.fee_rate)
    return {"pay": pay, "P": P, "cost": c, "pnl": (pay / c - 1.0) if c > 0 else 0.0,
            "fill_ok": _fill_ok(T, R, ent, prm.hi)}


def entry_record(row, ent: dict, feats: dict, prm: Params, lo: float, D: int, start: int, cap: int,
                 vol_total: float, T: list, R: list, U: list) -> dict:
    s = ent["s"]
    pay = row["pay0"] if s == 0 else row["pay1"]
    # комиссия — текущая для новых рынков (sports_fees_v3: 0.05), а не та, что была у старого рынка (v2: 0.03):
    # проверяем, сработает ли правило сейчас
    rate = prm.fee_rate
    P, c = cost(ent["price"], prm.slip, rate)
    pnl = (pay / c - 1.0) if c > 0 else 0.0
    # сколько $ прошло по цене в коридоре после входа — грубая оценка ёмкости (смотрит в будущее, только для справки)
    ie = bisect_right(T, ent["te"])
    hi = prm.hi + EPS
    cap_usd = 0.0
    for k in range(ie, len(T)):
        if T[k] >= cap:
            break
        qk = _q(R, k, s)
        if lo - EPS <= qk <= hi:
            cap_usd += U[k]
    fill_ok = _fill_ok(T, R, ent, prm.hi)
    # стоп-лосс: продаём, когда цена стороны опустилась до уровня (по цене той точки − запас − комиссия)
    min_after = ent["price"]
    stops = {lvl: None for lvl in STOP_LEVELS}
    for k in range(ent["idx"] + 1, len(T)):
        qk = _q(R, k, s)
        if qk < min_after:
            min_after = qk
        for lvl in STOP_LEVELS:
            if stops[lvl] is None and qk <= lvl + EPS:
                px = max(0.001, qk - prm.slip)
                stops[lvl] = (px - rate * px * (1.0 - px)) / c - 1.0
    rec = {
        "cid": row["cid"], "title": row["ev_title"] or row["question"], "question": row["question"],
        "game": row["game"], "kind": row["kind"], "map_no": row["map_no"], "bo": row["bo"],
        "league": row["league"] or "", "tier": _get(row, "tier"), "team": row["out0"] if s == 0 else row["out1"],
        "side": s,
        "lo": lo, "D": D, "start": start, "te": ent["te"], "price": round(ent["price"], 4), "P": round(P, 4),
        "cost": round(c, 5), "pay": pay, "win": 1 if pay >= 0.999 else 0, "pnl": round(pnl, 5),
        "vol_total": round(vol_total, 2), "to_end_min": round((cap - ent["te"]) / 60.0, 1),
        "band_usd_after": round(cap_usd, 2), "pending": 1 if ent["pending"] else 0, "fill_ok": fill_ok,
        "min_after": round(min_after, 4),
    }
    for lvl in STOP_LEVELS:
        v = stops[lvl]
        rec[f"sl{int(round(lvl * 100))}"] = round(v if v is not None else pnl, 5)
        rec[f"sl{int(round(lvl * 100))}_hit"] = 1 if v is not None else 0
    rec.update(feats)
    return rec


def analyze_market(row, path, truncated: bool, prm: Params, d_list=D_LIST, lo_list=LO_LIST,
                   finished_ts: int | None = None) -> tuple[dict | None, dict, str]:
    """Один рынок → (сводка, {(lo,D): вход}, причина пропуска или ''). Вход основного правила (prm.lo, prm.D) —
    со всеми признаками, остальные варианты — компактно."""
    if row["pay0"] is None or row["pay1"] is None:
        return None, {}, "нет итога"
    start = row["start_ts"]
    if not start:
        return None, {}, "нет времени начала"
    t, p, u, f = path
    T, R, U, S = prep(t, p, u, f)
    if len(T) < 5:
        return None, {}, "мало сделок"
    cap = settle_cap(T, R, prm.settle)
    if finished_ts and finished_ts > start:
        cap = min(cap, finished_ts)
    if T[-1] < start:
        return None, {}, "нет сделок после начала"
    if truncated and T[0] > start - 600:
        return None, {}, "история обрезана"        # лента от новых к старым не догружена до начала матча
    mrec = market_record(row, T, R, U, start, cap, truncated)
    mrec["early"] = early_entries(row, T, R, start, prm)      # run() забирает их в Result.early
    vol_total = mrec["volume_usd"]
    combos = {(prm.lo, D) for D in d_list} | {(lo, prm.D) for lo in lo_list if lo < prm.hi}
    out: dict = {}
    runs_cache: dict = {}
    for lo, D in sorted(combos):
        runs = runs_cache.get(lo)
        if runs is None:
            runs = runs_cache[lo] = runs_for(R, lo)
        ent = find_entry(T, R, runs, start, cap, lo, prm.hi, D)
        if ent is None:
            continue
        if (lo, D) == (prm.lo, prm.D):
            feats = features(T, R, U, S, start, ent, prm.hi)
            out[(lo, D)] = entry_record(row, ent, feats, prm, lo, D, start, cap, vol_total, T, R, U)
        else:
            out[(lo, D)] = compact_record(row, ent, prm, T, R)
    return mrec, out, ""


def run(prm: Params, kinds=("match", "map"), game_ok=None, d_list=D_LIST, lo_list=LO_LIST,
        rows_iter=None, progress=None) -> Result:
    """Анализ всех загруженных рынков. rows_iter — для тестов: [(row, path, truncated)]."""
    from src import storage
    res = Result(params=prm)
    it = rows_iter if rows_iter is not None else storage.iter_ok_markets(kinds)
    for k, (row, path, trunc) in enumerate(it):
        if game_ok is not None and not game_ok(row["game"]):
            continue
        res.n_markets += 1
        fin = _get(row, "ev_finished")
        mrec, ents, why = analyze_market(row, path, trunc, prm, d_list, lo_list, fin)
        if why:
            res.skipped[why] = res.skipped.get(why, 0) + 1
            continue
        res.early.extend(mrec.pop("early", None) or [])
        res.markets.append(mrec)
        for key, rec in ents.items():
            if key == res.key:
                res.entries.append(rec)
            else:
                res.acc.setdefault(key, Acc()).add(rec)
        if progress and k % 500 == 0:
            progress(k)
    res.entries.sort(key=lambda r: r["te"])
    res.early.sort(key=lambda r: r["te"])
    return res


# ---------------- статистика ----------------
def wilson(w: int, n: int, z: float = 1.96) -> tuple[float | None, float | None]:
    if n <= 0:
        return None, None
    p = w / n
    den = 1 + z * z / n
    c = (p + z * z / (2 * n)) / den
    h = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / den
    return c - h, c + h


def summarize(recs: list, stake: float = 100.0) -> dict:
    n = len(recs)
    w = sum(1 for r in recs if r["pay"] >= 0.999)
    lost = sum(1 for r in recs if r["pay"] <= 0.001)
    dec = w + lost
    lo95, hi95 = wilson(w, dec)
    out = {"n": n, "w": w, "l": lost, "void": n - dec, "win": (w / dec) if dec else None,
           "price": (sum(r["P"] for r in recs) / n) if n else None,
           "be": (sum(r["cost"] for r in recs) / n) if n else None,
           "ev": (sum(r["pnl"] for r in recs) / n) if n else None,
           "usd": sum(r["pnl"] for r in recs) * stake, "lo95": lo95, "hi95": hi95}
    return out


def verdict(sm: dict, min_n: int = 30) -> str:
    if sm["n"] == 0 or sm["win"] is None:
        return "·"
    if sm["w"] + sm["l"] < min_n:
        return "·"
    if sm["lo95"] is not None and sm["be"] is not None and sm["lo95"] > sm["be"]:
        return "✅"
    return "➕" if (sm["ev"] or 0) > 0 else "❌"


def group(recs: list, keyfn, order: list | None = None, stake: float = 100.0) -> list[tuple[str, dict]]:
    buckets: dict = {}
    for r in recs:
        k = keyfn(r)
        if k is None:
            continue
        buckets.setdefault(k, []).append(r)
    keys = order if order is not None else sorted(buckets, key=lambda x: -len(buckets[x]))
    return [(k, summarize(buckets[k], stake)) for k in keys if k in buckets]


def halves(recs: list) -> tuple[list, list]:
    if not recs:
        return [], []
    srt = sorted(recs, key=lambda r: r["te"])
    m = len(srt) // 2
    return srt[:m], srt[m:]


# ---------------- корзины признаков ----------------
def b_pre(r):
    x = r["pre"]
    return "<0.35" if x < 0.35 else "0.35–0.50" if x < 0.5 else "0.50–0.65" if x < 0.65 else \
        "0.65–0.80" if x < 0.8 else "≥0.80"


def b_min(r):
    x = r["min_live"]
    return "≥0.70" if x >= 0.7 else "0.50–0.70" if x >= 0.5 else "0.30–0.50" if x >= 0.3 else "<0.30"


def b_price(r):
    x = r["price"]
    return "0.90–0.92" if x < 0.92 else "0.92–0.94" if x < 0.94 else "0.94–0.96" if x < 0.96 else "0.96–0.98"


def b_mins(r):
    x = r["mins"]
    return "<15 мин" if x < 15 else "15–30" if x < 30 else "30–60" if x < 60 else "60–120" if x < 120 else "≥120"


def b_vol(r):
    x = r["vol_total"]
    return "<$5k" if x < 5000 else "$5–20k" if x < 20000 else "$20–100k" if x < 100000 else "≥$100k"


def b_rise60(r):
    x = r["rise60"]
    return "<+0.05" if x < 0.05 else "+0.05…0.15" if x < 0.15 else "≥+0.15 рывок"


def b_rise300(r):
    x = r["rise300"]
    return "<+0.10" if x < 0.10 else "+0.10…0.25" if x < 0.25 else "≥+0.25 рывок"


def b_flow(r):
    x = r["flow5"]
    return "против нас" if x < -0.3 else "за нас" if x > 0.3 else "ровно"


def b_vol10(r):
    x = r["vol10"]
    return "спокойно" if x < 0.01 else "средне" if x < 0.03 else "качели"


def b_cross(r):
    x = r["n_cross"]
    return "0" if x == 0 else "1" if x == 1 else "2" if x == 2 else "3+"


CONDS = [
    ("не был <0.50", lambda r: r["min_live"] >= 0.5),
    ("<0.50 не дольше 60с", lambda r: r["below_sec"] <= 60),
    ("фаворит до матча", lambda r: r["pre"] >= 0.5),
    ("до матча ≥0.65", lambda r: r["pre"] >= 0.65),
    ("без рывка 60с", lambda r: r["rise60"] < 0.15),
    ("без рывка 5м", lambda r: r["rise300"] < 0.25),
    ("не падал с ≥0.98", lambda r: not r["from_above"]),
    ("первая попытка", lambda r: r["prior"] == 0),
    ("не был в коридоре на старте", lambda r: not r["at_start"]),
    ("матч целиком", lambda r: r["kind"] == "match"),
    ("отдельная карта", lambda r: r["kind"] == "map"),
    ("CS2", lambda r: r["game"] == "CS2"),
    ("LoL", lambda r: r["game"] == "LoL"),
    ("Dota2", lambda r: r["game"] == "Dota2"),
    ("Valorant", lambda r: r["game"] == "Valorant"),
    ("Bo3", lambda r: r["bo"] == 3),
    ("турнир 1–3 уровня", lambda r: (r.get("tier") or 9) <= 3),
    ("объём ≥$20k", lambda r: r["vol_total"] >= 20000),
    ("в игре ≥30 мин", lambda r: r["mins"] >= 30),
    ("поток за нас", lambda r: r["flow5"] > 0.3),
    ("спокойно", lambda r: r["vol10"] < 0.01),
]


def candidates(recs: list, min_half: int = 30, top: int = 8, stake: float = 100.0) -> list[dict]:
    """Простые правила (1–2 условия), у которых EV > 0 в ОБЕИХ половинах периода. Ранжируем по худшей половине.
    Это кандидаты для бумаги, а не доказанная прибыль: правил перебрано много, часть «плюсов» — случайность."""
    h1, h2 = halves(recs)
    if not h1 or not h2:
        return []
    out = []
    n_c = len(CONDS)
    combos = [(i,) for i in range(n_c)] + [(i, j) for i in range(n_c) for j in range(i + 1, n_c)]
    for cmb in combos:
        def ok(r, cmb=cmb):
            return all(CONDS[i][1](r) for i in cmb)
        a = [r for r in h1 if ok(r)]
        b = [r for r in h2 if ok(r)]
        if len(a) < min_half or len(b) < min_half:
            continue
        sa, sb = summarize(a, stake), summarize(b, stake)
        if (sa["ev"] or 0) <= 0 or (sb["ev"] or 0) <= 0:
            continue
        sall = summarize(a + b, stake)
        out.append({"name": " + ".join(CONDS[i][0] for i in cmb), "all": sall, "h1": sa, "h2": sb,
                    "score": min(sa["ev"], sb["ev"])})
    out.sort(key=lambda x: -x["score"])
    return out[:top]
