"""
📊 Статистика теста по вариантам: сколько исполнилось бы, на сколько купили, итог, доля выигравших
акций, маркаут (что было с ценой после нашей покупки), срабатывания защиты.
"""
from __future__ import annotations
import math
import time
from collections import defaultdict
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from config import settings
from src import maker, storage


def tz() -> ZoneInfo:
    try:
        return ZoneInfo(settings.REPORT_TZ)
    except Exception:  # noqa: BLE001
        return ZoneInfo("UTC")


def day_start(now: float, days_back: int = 0) -> float:
    d = datetime.fromtimestamp(now, tz()).replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(days=days_back)
    return d.timestamp()


def summarize(fills: list[dict]) -> dict:
    s = dict(n=len(fills), shares=0.0, usd=0.0, settled=0, s_shares=0.0, s_usd=0.0, won_shares=0.0, pnl=0.0,
             open_usd=0.0, m5=0.0, m5w=0.0, m30=0.0, m30w=0.0)
    for f in fills:
        sh, usd = f["shares"] or 0.0, f["usd"] or 0.0
        s["shares"] += sh
        s["usd"] += usd
        if f["pnl"] is not None and f["won"] is not None:
            s["settled"] += 1
            s["s_shares"] += sh
            s["s_usd"] += usd
            s["won_shares"] += sh * f["won"]
            s["pnl"] += f["pnl"]
        else:
            s["open_usd"] += usd
        for k in ("5", "30"):
            v = f.get("mark" + k)
            if v is not None:
                s["m" + k] += v * sh
                s["m" + k + "w"] += sh
    return s


def line(s: dict) -> str:
    if not s["n"]:
        return "исполнений не было"
    out = f"{s['n']} исп., ${s['usd']:.2f}"
    if s["settled"]:
        pct = s["pnl"] / s["s_usd"] * 100 if s["s_usd"] else 0.0
        avg = s["s_usd"] / s["s_shares"] if s["s_shares"] else 0.0
        out += (f" → {s['pnl']:+.2f}$ ({pct:+.1f}%), выиграло {s['won_shares'] / s['s_shares'] * 100:.0f}% акций "
                f"по ср. {avg:.2f}")
    if s["open_usd"] > 0.005:
        out += f"; ждут итога ${s['open_usd']:.2f}"
    return out


def marks(s: dict) -> str:
    parts = []
    for k in ("5", "30"):
        if s["m" + k + "w"] > 0:
            parts.append(f"через {k} с {s['m' + k] / s['m' + k + 'w'] * 100:+.2f}¢")
    return ", ".join(parts)


def tstat(fills: list[dict]) -> tuple[float | None, int]:
    """t по окнам: итог $ каждого окна, где вариант покупал (только закрытые окна) → среднее / его ошибка.
    (None, n) — окон меньше 5 или все итоги одинаковые."""
    per = defaultdict(float)
    for f in fills:
        if f["pnl"] is not None:
            per[(f["asset"], f["tf"], f["start_ts"])] += f["pnl"]
    xs = list(per.values())
    n = len(xs)
    if n < 5:
        return None, n
    mean = sum(xs) / n
    var = sum((x - mean) ** 2 for x in xs) / (n - 1)
    if var <= 0:
        return None, n
    return mean / math.sqrt(var / n), n


def t_part(fills: list[dict]) -> str:
    t, n = tstat(fills)
    return f"t {t:+.1f} по {n} окнам" if t is not None else (f"{n} окон" if n else "")


def _var(f: dict) -> str:
    return f.get("variant") or "A"


def _by(fills: list[dict], key) -> dict:
    g = defaultdict(list)
    for f in fills:
        g[key(f)].append(f)
    return g


def _market(f: dict) -> str:
    return f"{(f['asset'] or '?').upper()} {f['tf']}"


def stats_text(now: float | None = None) -> str:
    now = time.time() if now is None else now
    t_today, t_week = day_start(now), day_start(now, 6)
    allf = storage.fills_between(0, now + 1)
    byv = _by(allf, _var)
    on = maker.enabled_variants()
    lines = ["📊 Тест мейкера — без денег, заявки воображаемые.",
             "Варианты работают параллельно на одних и тех же рынках — смотрим, какое правило лучше.", ""]
    since = storage.get_setting("schema_since")
    if since:
        rows = []
        for v in list(maker.VARIANTS) + ["R"]:
            fl = [f for f in byv.get(v, []) if f["ts"] >= float(since)]
            if v not in on and not fl:
                continue
            sm = summarize(fl)
            parts = [f"{sm['pnl']:+.2f}$" if sm["settled"] else "итога ещё нет"]
            tp = t_part(fl)
            if tp:
                parts.append(tp)
            if sm["m5w"] > 0:
                parts.append(f"маркаут 5 с {sm['m5'] / sm['m5w'] * 100:+.2f}¢")
            rows.append(f"  {v}: " + ", ".join(parts))
        if rows:
            label = datetime.fromtimestamp(float(since), tz()).strftime("%d.%m %H:%M")
            lines += [f"⚔️ С обновления ({label}) — одни и те же окна, сравнивай A↔I, I↔J, J↔L, S↔R, T↔U:"] + rows + [
                "  t выше +2 на 150+ окнах — правило правда зарабатывает; маркаут 5 с ≥ 0 — нас перестали «обстреливать».",
                ""]
    off_lines = []
    for v in ["R"] + list(maker.VARIANTS):
        fv = byv.get(v, [])
        if not fv and (v == "R" or v not in on):
            continue
        if v not in on and v != "R":
            off_lines.append(f"  {v} (выключен), всё время: {line(summarize(fv))}")
            continue
        lines.append(maker.variant_text(v))
        if not fv:
            lines.append("  исполнений пока не было")
        week = [f for f in fv if f["ts"] >= t_week]
        for name, fl in (("сегодня", [f for f in fv if f["ts"] >= t_today]),
                         ("7 дней", week if len(week) < len(fv) else []), ("всё время", fv)):
            if fl:
                lines.append(f"  {name}: {line(summarize(fl))}")
        if fv:
            for k, fl in sorted(_by(fv, _market).items()):
                lines.append(f"  {k}, всё время: {line(summarize(fl))}")
            m = marks(summarize(week))
            if m:
                lines.append(f"  маркаут 7 дней: {m}")
        lines.append("")
    if off_lines:
        lines += ["Выключенные:"] + off_lines + [""]
    old = [v for v in maker.OLD_VARIANTS if byv.get(v)]
    if old:
        lines.append("Первый тест (ночь на 06.12, без паузы после исполнения — с новыми не сравнивать):")
        for v in old:
            lines.append(f"  {v}: {line(summarize(byv[v]))}")
        lines.append("")
    if allf:
        lines.append("По дням, итог $:")
        for d in range(6, -1, -1):
            a, b = day_start(now, d), (day_start(now, d - 1) if d else now + 1)
            fl = [f for f in allf if a <= f["ts"] < b]
            if fl:
                label = datetime.fromtimestamp(a, tz()).strftime("%d.%m")
                parts = [f"{v} {summarize(g)['pnl']:+.2f}" for v, g in sorted(_by(fl, _var).items())]
                lines.append(f"  {label}: " + ", ".join(parts))
        lines += ["", "Маркаут — цена нашей стороны через 5 и 30 с после покупки минус наша цена. Минус — после "
                      "наших покупок цена чаще падала: нас «обстреливают» быстрые."]
    g_day = storage.guards_between(t_today, now + 1)
    g_week = storage.guards_between(t_week, now + 1)
    lines += ["", f"🛡 Защита сняла заявки: сегодня {len(g_day)} раз, за 7 дней {len(g_week)}."]
    w_day = storage.windows_between(t_today - 900, now + 1)
    fg = {tf: sum(int(w.get("fast_guards") or 0) for w in w_day if w["tf"] == tf) for tf in ("5m", "15m")}
    if any(fg.values()):
        lines.append(f"⚡ Рывков Binance против стороны сегодня: в окнах 5m — {fg['5m']}, 15m — {fg['15m']}.")
    wins = storage.windows_between(t_week - 3600, now + 1)
    quoted = [w for w in wins if (w["quotes"] or 0) > 0]
    if quoted:
        filled = [w for w in quoted if (w["fills"] or 0) > 0]
        lines.append(f"Окна за 7 дней: котировали в {len(quoted)}, исполнения были в {len(filled)}.")
    return "\n".join(lines)


def day_report_text(now: float | None = None) -> str:
    """Итог прошедших суток (по REPORT_TZ) — для сообщения раз в сутки."""
    now = time.time() if now is None else now
    a, b = day_start(now, 1), day_start(now)
    fl = storage.fills_between(a, b)
    allf = storage.fills_between(0, now + 1)
    label = datetime.fromtimestamp(a, tz()).strftime("%d.%m.%Y")
    lines = [f"🧪 Мейкер, итог за {label} (тест, без денег):"]
    byd, bya = _by(fl, _var), _by(allf, _var)
    for v in ["R"] + list(maker.VARIANTS) + list(maker.OLD_VARIANTS):
        if v not in byd and v not in bya:
            continue
        lines.append(f"{maker.variant_text(v)}: {line(summarize(byd.get(v, [])))}")
        tp = t_part(bya.get(v, []))
        lines.append(f"  всё время: {line(summarize(bya.get(v, [])))}" + (f"; {tp}" if tp else ""))
    if not fl:
        lines.append("За сутки исполнений не было.")
    lines.append(f"🛡 Защита: {len(storage.guards_between(a, b))} раз.")
    return "\n".join(lines)


def today_line(now: float | None = None) -> str:
    now = time.time() if now is None else now
    fl = storage.fills_between(day_start(now), now + 1)
    if not fl:
        return "Сегодня исполнений пока не было."
    parts = []
    for v, g in sorted(_by(fl, _var).items()):
        s = summarize(g)
        parts.append(f"{v} {s['pnl']:+.2f}$ ({s['n']} исп.)" + (f", ждут ${s['open_usd']:.0f}" if s["open_usd"] >= 1 else ""))
    return "Сегодня: " + "; ".join(parts)
