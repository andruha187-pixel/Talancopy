"""
Текст отчёта по гипотезам для Telegram (HTML, моноширинные таблицы) и файлы CSV.

Колонки таблиц: n — входов; вин% — доля выигрышей; безуб — точка безубыточности (цена+запас+комиссия);
EV — средний результат на $1 ставки; $ — итог при ставке STAKE на каждый вход. Отметки: ✅ — плюс доказан
(нижняя граница 95% выше безубытка), ➕ — плюс, но может быть случайностью, ❌ — минус, · — мало данных (<30).
"""
from __future__ import annotations
import csv
import os
import time

from src import analysis as A
from src.util import esc, money, msk, pct, spct

COLS_HDR = f"{'группа':<17}{'n':>5}{'вин%':>6}{'безуб':>6}{'EV':>7}"


def _row(label: str, sm: dict) -> str:
    win = f"{sm['win'] * 100:.1f}" if sm["win"] is not None else "—"
    be = f"{sm['be'] * 100:.1f}" if sm["be"] is not None else "—"
    ev = spct(sm["ev"]) if sm["ev"] is not None else "—"
    return f"{label[:17]:<17}{sm['n']:>5}{win:>6}{be:>6}{ev:>7} {A.verdict(sm)}"


def table(title: str, rows: list[tuple[str, dict]], note: str = "") -> str:
    if not rows:
        return ""
    body = "\n".join([COLS_HDR] + [_row(lbl, sm) for lbl, sm in rows])
    out = f"<b>{esc(title)}</b>\n<pre>{esc(body)}</pre>"
    if note:
        out += f"\n<i>{esc(note)}</i>"
    return out


def overview(res: A.Result) -> str:
    prm = res.params
    main = res.main()
    sm = A.summarize(main, prm.stake)
    games: dict = {}
    for m in res.markets:
        games[m["game"]] = games.get(m["game"], 0) + 1
    kinds: dict = {}
    for m in res.markets:
        kinds[m["kind"]] = kinds.get(m["kind"], 0) + 1
    first = min((m["start"] for m in res.markets), default=None)
    last = max((m["start"] for m in res.markets), default=None)
    skipped = ", ".join(f"{k}: {v}" for k, v in res.skipped.items()) or "нет"
    lines = [
        "<b>📈 Киберспорт: «фаворит по 0.90–0.98 в игре» — проверка на истории</b>",
        f"Рынков в анализе: {len(res.markets)} (матч целиком {kinds.get('match', 0)}, карты {kinds.get('map', 0)}); "
        f"период {msk(first, '%d.%m.%y')} – {msk(last, '%d.%m.%y')}.",
        "Игры: " + ", ".join(f"{g} {n}" for g, n in sorted(games.items(), key=lambda x: -x[1])),
        f"Пропущено: {skipped}.",
        "",
        f"<b>Правило:</b> в игре цена стороны ≥{prm.lo:.2f} держится {prm.D} с → покупаем, если ≤{prm.hi:.2f}; "
        f"платим цену +{prm.slip * 100:.0f}¢ и комиссию {prm.fee_rate:g}·p·(1−p); вход один на рынок.",
    ]
    if sm["n"]:
        lines += [
            f"Входов: {sm['n']} — выиграно {sm['w']}, проиграно {sm['l']}"
            + (f", отменено {sm['void']}" if sm["void"] else "") + ".",
            f"Доля побед {pct(sm['win'])} (95%: {pct(sm['lo95'])}–{pct(sm['hi95'])}) при безубытке "
            f"{pct(sm['be'])}. EV {spct(sm['ev'], 2)} на $1 → {money(sm['usd'])} при ${prm.stake:g} на вход. "
            f"{A.verdict(sm)}",
        ]
    else:
        lines.append("Входов по правилу нет — история ещё не загружена или рынков мало.")
    return "\n".join(lines)


def speed_and_threshold(res: A.Result) -> str:
    prm = res.params
    rows_d = []
    for D in sorted(set(A.D_LIST) | {prm.D}):
        sm = res.summary((prm.lo, D))
        if sm is not None:
            rows_d.append((f"подтвержд. {D} с", sm))
    rows_lo = []
    for lo in sorted(set(A.LO_LIST) | {prm.lo}):
        sm = res.summary((lo, prm.D))
        if sm is not None and lo < prm.hi:
            rows_lo.append((f"от {lo:.2f}", sm))
    parts = [
        table("⏱ Сколько ждать после касания коридора", rows_d,
              "0 с — купить на первой же сделке в коридоре (так быстро не успеть: у спорта задержка ордеров). "
              "Если плюс есть только при 0 с — это «исход уже решён», а не преимущество."),
        table("🧾 Была ли покупка возможна", A.group(res.main(), lambda r: "да, сделки были" if r["fill_ok"]
                                                     else "сделок не было", ["да, сделки были", "сделок не было"],
                                                     prm.stake),
              "«Сделок не было» — за 60 с после входа никто не торговал по цене не дороже верхней границы: такой "
              "вход мог не исполниться. Если плюс только там — он бумажный."),
        table(f"🎚 С какой цены входить (до {prm.hi:.2f}, ждём {prm.D} с)", rows_lo),
        table("💲 Цена входа (калибровка)", A.group(res.main(), A.b_price,
                                                    ["0.90–0.92", "0.92–0.94", "0.94–0.96", "0.96–0.98"], prm.stake),
              "Если вин% в корзине выше безубытка — рынок недооценивает фаворита на этой цене."),
    ]
    return "\n\n".join(p for p in parts if p)


def user_hypothesis(res: A.Result) -> str:
    prm = res.params
    main = res.main()

    def h1(r):
        return "ни разу ниже" if r["min_live"] >= 0.5 else "был ниже 0.50"

    def h1held(r):
        return "≤60 с ниже 0.50" if r["below_sec"] <= 60 else ">60 с ниже 0.50"

    def h2x(r):
        fav, fell = r["pre"] >= 0.5, r["min_live"] < 0.5
        if fav and not fell:
            return "фаворит, не падал"
        return "фаворит, падал" if fav else "андердог→камбэк"

    parts = [
        table("👤 Твоя гипотеза: цена фаворита ни разу не была ниже соперника (с начала игры до входа)",
              A.group(main, h1, ["ни разу ниже", "был ниже 0.50"], prm.stake)),
        table("То же, но короткие провалы (≤60 с) не считаем",
              A.group(main, h1held, ["≤60 с ниже 0.50", ">60 с ниже 0.50"], prm.stake)),
        table("Минимум цены в игре до входа", A.group(main, A.b_min, ["≥0.70", "0.50–0.70", "0.30–0.50", "<0.30"],
                                                       prm.stake)),
        table("До матча × в игре", A.group(main, h2x, ["фаворит, не падал", "фаворит, падал", "андердог→камбэк"],
                                           prm.stake),
              "«фаворит·не падал» — твой основной сценарий; «андердог·падал» — камбэк аутсайдера."),
        table("Сколько раз лидер менялся (пересечения 0.50)", A.group(main, A.b_cross, ["0", "1", "2", "3+"],
                                                                     prm.stake)),
    ]
    return "\n\n".join(p for p in parts if p)


def my_hypotheses(res: A.Result) -> str:
    prm = res.params
    main = res.main()
    yn = {1: "да", 0: "нет"}
    parts = [
        table("Цена до матча (стороны, которую покупаем)",
              A.group(main, A.b_pre, ["<0.35", "0.35–0.50", "0.50–0.65", "0.65–0.80", "≥0.80"], prm.stake)),
        table("Рывок за 60 с до входа", A.group(main, A.b_rise60, ["<+0.05", "+0.05…0.15", "≥+0.15 рывок"],
                                                 prm.stake),
              "Рывок = решающее событие (раунд/драка). Плавный рост — давление без ясного решения."),
        table("Рост за 5 мин", A.group(main, A.b_rise300, ["<+0.10", "+0.10…0.25", "≥+0.25 рывок"], prm.stake)),
        table("Падал в коридор сверху (был ≥0.98)", A.group(main, lambda r: yn[r["from_above"]], ["нет", "да"],
                                                            prm.stake)),
        table("Неудачных касаний до входа", A.group(main, lambda r: "0" if r["prior"] == 0 else
                                                   ("1" if r["prior"] == 1 else "2+"), ["0", "1", "2+"], prm.stake)),
        table("Уже был в коридоре на старте", A.group(main, lambda r: yn[r["at_start"]], ["нет", "да"], prm.stake)),
        table("Сколько идёт игра к моменту входа",
              A.group(main, A.b_mins, ["<15 мин", "15–30", "30–60", "60–120", "≥120"], prm.stake)),
        table("Поток сделок за 5 мин", A.group(main, A.b_flow, ["против нас", "ровно", "за нас"], prm.stake)),
        table("Качели цены за 10 мин", A.group(main, A.b_vol10, ["спокойно", "средне", "качели"], prm.stake)),
    ]
    return "\n\n".join(p for p in parts if p)


def segments(res: A.Result) -> str:
    prm = res.params
    main = res.main()
    leagues = [k for k, _ in A.group(main, lambda r: r["league"] or None, None, prm.stake)[:8]]

    def kind_lbl(r):
        if r["kind"] == "match":
            return "матч целиком"
        return f"карта {r['map_no']}" if r["map_no"] else "карта ?"

    parts = [
        table("Игра", A.group(main, lambda r: r["game"], None, prm.stake)),
        table("Рынок", A.group(main, kind_lbl, None, prm.stake)),
        table("Формат", A.group(main, lambda r: f"Bo{r['bo']}" if r["bo"] else "Bo?", None, prm.stake)),
        table("Объём рынка", A.group(main, A.b_vol, ["<$5k", "$5–20k", "$20–100k", "≥$100k"], prm.stake)),
        table("Уровень турнира (1 — топ, 5 — низший)",
              A.group(main, lambda r: f"уровень {r['tier']}" if r.get("tier") else "не указан",
                      [f"уровень {k}" for k in range(1, 6)] + ["не указан"], prm.stake),
              "На низших уровнях рынок тоньше и цена может «отставать» — но там же выше риск договорных матчей."),
        table("Турнир (топ-8 по числу входов)", A.group([r for r in main if r["league"] in leagues],
                                                        lambda r: r["league"], None, prm.stake)),
    ]
    return "\n\n".join(p for p in parts if p)


def stability(res: A.Result) -> str:
    prm = res.params
    main = res.main()
    h1, h2 = A.halves(main)
    if not h1 or not h2:
        return ""
    rows = [(f"1-я пол. до {msk(h1[-1]['te'], '%d.%m')}", A.summarize(h1, prm.stake)),
            ("2-я половина", A.summarize(h2, prm.stake))]
    g1 = [r for r in h1 if r["min_live"] >= 0.5]
    g2 = [r for r in h2 if r["min_live"] >= 0.5]
    rows += [("твоя: 1-я пол.", A.summarize(g1, prm.stake)), ("твоя: 2-я пол.", A.summarize(g2, prm.stake))]
    out = table("🔁 Устойчивость во времени", rows, "Правилу верим, только если плюс есть в обеих половинах.")
    cands = A.candidates(main, stake=prm.stake)
    if cands:
        lines = []
        for c in cands:
            a = c["all"]
            lines.append(f"• {esc(c['name'])}: n={a['n']}, вин {pct(a['win'])} при безуб. {pct(a['be'])}, "
                         f"EV {spct(a['ev'])} (половины {spct(c['h1']['ev'])} / {spct(c['h2']['ev'])}) "
                         f"{A.verdict(a)}")
        out += ("\n\n<b>🧪 Кандидаты в правила (плюс в обеих половинах)</b>\n" + "\n".join(lines) +
                "\n<i>Перебрано ~200 сочетаний условий — часть плюсов случайна. Проверяем на бумаге, "
                "прежде чем ставить деньги.</i>")
    return out


def stoploss(res: A.Result) -> str:
    prm = res.params
    main = res.main()
    if not main:
        return ""
    n = len(main)
    base = sum(r["pnl"] for r in main)
    hdr = f"{'вариант':<11}{'сраб.':>6}{'зря':>6}{'EV':>8}{'$':>10}"
    lines = [hdr, f"{'без стопа':<11}{'—':>6}{'—':>6}{spct(base / n):>8}{money(base * prm.stake):>10}"]
    for lvl in A.STOP_LEVELS:
        key = f"sl{int(round(lvl * 100))}"
        tot = sum(r[key] for r in main)
        hit = [r for r in main if r[key + "_hit"]]
        wasted = sum(1 for r in hit if r["win"])        # стоп сработал, а ставка бы выиграла
        label = "стоп " + format(lvl, ".2f")
        lines.append(f"{label:<11}{len(hit):>6}{wasted:>6}{spct(tot / n):>8}{money(tot * prm.stake):>10}")
    return ("<b>🛑 Стоп-лосс</b> (продать, если цена стороны упала до уровня; продажа −1¢ и комиссия)\n<pre>"
            + esc("\n".join(lines)) + "</pre>\n<i>«сраб.» — сколько раз стоп продал; «зря» — из них ставка потом "
            "всё равно выиграла бы. Цена в киберспорте часто падает скачком, поэтому стоп исполняется хуже "
            "уровня (это учтено: продаём по цене первой сделки ниже уровня).</i>")


def capacity(res: A.Result) -> str:
    main = res.main()
    if not main:
        return ""
    caps = sorted(r["band_usd_after"] for r in main)
    med = caps[len(caps) // 2]
    q25 = caps[len(caps) // 4]
    to_end = sorted(r["to_end_min"] for r in main)
    return ("<b>💧 Ёмкость</b>\n"
            f"После входа и до конца по цене в коридоре прошло сделок на ${med:,.0f} (медиана; у четверти рынков "
            f"меньше ${q25:,.0f}). От входа до решения исхода — {to_end[len(to_end) // 2]:.0f} мин (медиана). "
            "Это грубая оценка: сколько можно было бы купить, не двигая цену.")


def early_surge(res: A.Result) -> str:
    """Правила F/G на истории: фаворит до матча в коридоре рванул вверх в первые минуты → покупаем его сразу."""
    prm = res.params
    if not prm.early_rises:
        return ""
    rows = []
    for code, rise in prm.early_rises:
        recs = [r for r in res.early if r["rule"] == code]
        if not recs:
            continue
        h1, h2 = A.halves(recs)
        rows.append((f"{code} +{rise:.2f} все", A.summarize(recs, prm.stake)))
        if h1 and h2:
            rows += [(f"{code} 1-я половина", A.summarize(h1, prm.stake)),
                     (f"{code} 2-я половина", A.summarize(h2, prm.stake))]
    if not rows:
        return ""
    note = (f"Фаворит до матча {prm.early_lo:.2f}–{prm.early_hi:.2f}; в первые {prm.early_win // 60} мин от начала "
            f"по расписанию его цена выросла на порог → покупаем по ней +{prm.slip * 100:.0f}¢ и комиссия, держим "
            "до конца. Только матч целиком и 1-я карта. На бумаге — те же F и G.")
    return table("🚀 Рывок фаворита в начале (F, G)", rows, note)


def build(res: A.Result) -> list[str]:
    """Отчёт кусками ≤ 3900 символов (лимит Telegram 4096)."""
    blocks = [overview(res), speed_and_threshold(res), user_hypothesis(res), my_hypotheses(res), segments(res),
              stability(res), early_surge(res), stoploss(res), capacity(res)]
    out: list[str] = []
    for b in blocks:
        if not b:
            continue
        for chunk in _split(b, 3900):
            out.append(chunk)
    return out


def _split(text: str, limit: int) -> list[str]:
    if len(text) <= limit:
        return [text]
    parts, cur = [], ""
    for para in text.split("\n\n"):
        if len(cur) + len(para) + 2 > limit and cur:
            parts.append(cur)
            cur = ""
        cur = (cur + "\n\n" + para) if cur else para
    if cur:
        parts.append(cur)
    return parts


ENTRY_FIELDS = ["cid", "title", "question", "game", "kind", "map_no", "bo", "league", "tier", "team", "side",
                "lo", "D", "start", "te", "price", "P", "cost", "pay", "win", "pnl", "pre", "min_live", "max_live", "below_sec",
                "n_cross", "rise60", "rise300", "mins", "age", "prior", "from_above", "at_start", "vol_live", "flow5",
                "vol10", "vol_total", "to_end_min", "band_usd_after", "pending", "fill_ok", "min_after",
                "sl85", "sl85_hit", "sl80", "sl80_hit", "sl70", "sl70_hit", "sl60", "sl60_hit", "sl50", "sl50_hit"]
MARKET_FIELDS = ["cid", "title", "game", "kind", "map_no", "bo", "league", "tier", "start", "cap", "n", "pre0",
                 "pay0", "volume_usd", "truncated", "out0", "out1"]
EARLY_FIELDS = ["rule", "cid", "title", "game", "kind", "map_no", "team", "side", "start", "te", "mins", "pre", "rise",
                "price", "P", "cost", "pay", "win", "pnl"]


def write_csvs(res: A.Result, folder: str) -> list[str]:
    os.makedirs(folder, exist_ok=True)
    stamp = time.strftime("%Y%m%d_%H%M", time.gmtime())
    paths = []
    p1 = os.path.join(folder, f"esports_entries_{stamp}.csv")
    with open(p1, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=ENTRY_FIELDS, extrasaction="ignore")
        w.writeheader()
        for r in res.entries:
            w.writerow(r)
    paths.append(p1)
    p3 = os.path.join(folder, f"esports_variants_{stamp}.csv")
    with open(p3, "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["lo", "D", "n", "won", "lost", "void", "win", "be", "ev", "usd", "fill_ok"])
        keys = sorted(set(res.acc) | {res.key})
        for key in keys:
            sm = res.summary(key)
            if sm:
                w.writerow([key[0], key[1], sm["n"], sm["w"], sm["l"], sm["void"], sm["win"], sm["be"], sm["ev"],
                            round(sm["usd"], 2), sm.get("fill", sum(r["fill_ok"] for r in res.entries)
                                                        if key == res.key else None)])
    paths.append(p3)
    p2 = os.path.join(folder, f"esports_markets_{stamp}.csv")
    with open(p2, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=MARKET_FIELDS, extrasaction="ignore")
        w.writeheader()
        for m in res.markets:
            w.writerow(m)
    paths.append(p2)
    if res.early:
        p4 = os.path.join(folder, f"esports_early_{stamp}.csv")
        with open(p4, "w", newline="", encoding="utf-8") as fh:
            w = csv.DictWriter(fh, fieldnames=EARLY_FIELDS, extrasaction="ignore")
            w.writeheader()
            for r in res.early:
                w.writerow(r)
        paths.append(p4)
    return paths
