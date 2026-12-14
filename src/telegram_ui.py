"""
Telegram: меню, отчёт, бумага, живые матчи, история, настройки, выгрузки, диагностика.
Управлять может только чат из TELEGRAM_CHAT_ID. Денег бот не трогает — ключей кошелька у него нет.
"""
from __future__ import annotations
import asyncio
import logging
import os
import time

from telegram import InlineKeyboardButton as Btn, InlineKeyboardMarkup, Update
from telegram.ext import Application, CallbackQueryHandler, CommandHandler, ContextTypes

from config import settings
from src import analysis as A
from src import backfill, exporter, live, report, runtime_state, sports_ws, storage
from src.net import api
from src.util import esc, money, msk, now

log = logging.getLogger("esports.tg")
_app: Application | None = None
_busy: dict = {"report": False, "export": False, "diag": False}
_last: dict = {"result": None, "csv": [], "ts": 0.0}

GAMES_CYCLE = ["all", "CS2", "LoL", "Dota2", "Valorant"]
KINDS_CYCLE = ["match,map", "match", "map"]
KINDS_TXT = {"match,map": "матч + карты", "match": "только матч", "map": "только карты"}


# ---------------- тексты экранов ----------------
def params() -> A.Params:
    return A.Params(lo=float(runtime_state.get("band_lo")), hi=float(runtime_state.get("band_hi")),
                    D=int(runtime_state.get("confirm_sec")), slip=settings.SLIP, fee_rate=settings.FEE_RATE,
                    settle=settings.SETTLE_PRICE, stake=float(runtime_state.get("stake")),
                    early_lo=settings.EARLY_PRE_LO, early_hi=settings.EARLY_PRE_HI,
                    early_win=int(settings.EARLY_WINDOW_MIN * 60),
                    early_rises=tuple((code, rise) for code, _, rise in live.early_rules()))


def early_line() -> str:
    if not settings.EARLY_ON:
        return "Рывок фаворита (F/G): выключен."
    rs = live.early_rules()
    return (f"Рывок фаворита (F/G): до матча {settings.EARLY_PRE_LO:.2f}–{settings.EARLY_PRE_HI:.2f}, "
            f"в первые {settings.EARLY_WINDOW_MIN:g} мин вырос на " + " / ".join(f"+{r:.2f}" for _, _, r in rs) + ".")


def rule_line() -> str:
    p = params()
    games = runtime_state.get("games")
    return (f"Правило: {p.lo:.2f}–{p.hi:.2f}, держится {p.D} с; ставка ${p.stake:g} (условно); "
            f"{KINDS_TXT.get(runtime_state.get('kinds'), runtime_state.get('kinds'))}; "
            f"игры: {'все' if games == 'all' else games}.")


def hist_line() -> str:
    c = storage.counts()
    ok = c.get("ok_match", 0) + c.get("ok_map", 0)
    line = (f"История: к анализу {ok} рынков (матчей {c.get('ok_match', 0)}, карт {c.get('ok_map', 0)})"
            + (f" за {msk(c['first_ts'], '%d.%m')}–{msk(c['last_ts'], '%d.%m')}" if c.get("first_ts") else "") + ".")
    st = backfill.STATE
    if st["running"]:
        left = max(0, st["queued"] - st["done"])
        el = time.time() - st["started"]
        eta = ""
        if st["done"] >= 20 and el > 0 and left:
            eta = f", осталось ≈{left / (st['done'] / el) / 60:.0f} мин"
        line += (f"\n⏳ Загрузка {st['days']} дн.: {st['phase']} — событий {st['events']}, "
                 f"сделки {st['done']}/{max(st['queued'], st['done'])} (ок {st['ok']}, пусто {st['empty']}, "
                 f"ошибок {st['err']}){eta}.")
    elif c.get("m_new"):
        line += f" Ждут загрузки: {c['m_new']}."
    return line


def main_text() -> str:
    live_n = sum(1 for m in live.TRACK.values() if now() >= m.start and not m.finished)
    open_n = storage.q1("SELECT COUNT(*) n FROM paper WHERE status IN ('open','pending')")["n"]
    all_n = storage.q1("SELECT COUNT(*) n FROM paper")["n"]
    return "\n".join([
        "🎮 <b>Киберспорт: исследование</b> (только данные и бумага — денег не трогает)",
        esc(hist_line()),
        f"Идут сейчас: {live_n} рынков (слежу за {len(live.TRACK)}); бумага: открыто {open_n}, всего {all_n}.",
        esc(rule_line()),
        esc(early_line()),
    ])


def main_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [Btn("📈 Отчёт", callback_data="do:report"), Btn("🧪 Бумага", callback_data="go:paper")],
        [Btn("📡 В игре", callback_data="go:live"), Btn("📥 История", callback_data="go:hist")],
        [Btn("⚙️ Настройки", callback_data="go:set"), Btn("💾 Выгрузка", callback_data="go:exp")],
        [Btn("🩺 Диагностика", callback_data="do:diag"), Btn("🔄 Обновить", callback_data="go:main")],
    ])


def back_kb(extra: list | None = None) -> InlineKeyboardMarkup:
    rows = list(extra or [])
    rows.append([Btn("⬅️ Меню", callback_data="go:main")])
    return InlineKeyboardMarkup(rows)


def paper_text(since: float = 0.0) -> str:
    st = live.paper_stats(since)
    head = "за 24 ч" if since else "за всё время"
    lines = [f"🧪 <b>Бумага {head}</b> (ставка ${float(runtime_state.get('stake')):g} на вход, без денег)"]
    for r in st:
        done = r["won"] + r["lost"] + r["void"]
        avg = f", ср. цена {r['avg_price']:.3f}" if r["avg_price"] else ""
        roi = f" ({r['pnl'] / r['stake'] * 100:+.1f}%)" if r["stake"] else ""
        lines.append(f"<b>{r['rule']}</b> {esc(r['name'])}: сделок {done} — ✅{r['won']} ❌{r['lost']}"
                     + (f" ↩️{r['void']}" if r["void"] else "")
                     + f", открыто {r['open']}, упущено {r['missed']} · итог {money(r['pnl'])}{roi}{avg}")
    early = sorted(live.early_codes())
    ph = ",".join("?" * len(early))
    marks = {"won": "✅", "lost": "❌", "void": "↩️", "missed": "⏭", "open": "⏳", "pending": "⏳"}

    def entry_line(r, others: list) -> str:
        pr = f"{r['price']:.3f}" if r["price"] else "—"
        pnl = f" {money(r['pnl'])}" if r["pnl"] is not None else ""
        kind = {"match": "матч", "map": "карта"}.get(r["kind"] or "", r["kind"] or "")
        return (f"• {msk(r['t_signal'])} {esc(r['game'])} {kind} {esc((r['title'] or '')[:40])} — "
                f"{esc(r['team'])} {pr} {marks.get(r['status'], '·')}{pnl}"
                + (f" [{','.join(others)}]" if others else ""))

    rows = storage.q("SELECT * FROM paper WHERE rule='A' ORDER BY t_signal DESC LIMIT 8")
    if rows:
        lines.append("\nПоследние входы (правило A; в скобках — какие ещё правила совпали):")
        for r in rows:
            others = [x["rule"] for x in storage.q(
                f"SELECT rule FROM paper WHERE cid=? AND rule!='A' AND rule NOT IN ({ph}) ORDER BY rule",
                (r["cid"], *early))]
            lines.append(entry_line(r, others))
    rows = storage.q(f"SELECT * FROM paper WHERE rule IN ({ph}) ORDER BY t_signal DESC, rule LIMIT 20", tuple(early))
    if rows:
        lines.append("\nПоследние входы «рывок фаворита» (F/G — отдельный вход в начале матча):")
        groups: dict = {}
        for r in rows:                              # F и G в один момент — один вход, одной строкой
            groups.setdefault((r["cid"], r["t_signal"]), []).append(r)
        for rs in list(groups.values())[:5]:
            lines.append(entry_line(rs[0], [x["rule"] for x in rs]))
    lines.append("\n<i>A — все входы, B — ни разу ниже соперника (твоя гипотеза), C — B без рывка, "
                 "D — B и фаворит до матча ≥0.65, E — камбэк (для сравнения). "
                 f"F/G — фаворит до матча {settings.EARLY_PRE_LO:.2f}–{settings.EARLY_PRE_HI:.2f} рванул вверх "
                 f"в первые {settings.EARLY_WINDOW_MIN:g} мин: покупаем его сразу (архив: F ≈ +2.6%, G ≈ +1.4%).</i>")
    return "\n".join(lines)


def _score(m) -> str:
    row = live.ws_row(m)
    sc = str((row or {}).get("score") or m.ev_score or "")
    per = str((row or {}).get("period") or m.ev_period or "")
    if not sc:
        return ""
    if "|" in sc:                                   # "13-2,13-8,NA|1-0|Bo3" → счёт по картам 1-0
        parts = sc.split("|")
        sc = parts[1] if len(parts) > 1 else sc
    return f", по картам {sc}" + (f", карта {per}" if per and "/" in per else "")


def live_text() -> str:
    t = now()
    ms = list(live.TRACK.values())
    playing = sorted([m for m in ms if t >= m.start and not m.finished], key=lambda m: -m.start)
    with_book = [m for m in playing if (m.last_book or {}).get("ask0") is not None
                 and (m.last_book or {}).get("ask1") is not None]
    finished = [m for m in ms if m.finished]
    soon = [m for m in ms if t < m.start]
    lines = [f"📡 <b>Идут сейчас: {len(playing)}</b> (с ценами {len(with_book)}) · сыграны, ждут итога: "
             f"{len(finished)} · скоро начнутся: {len(soon)}"]
    for m in playing[:15]:
        b = m.last_book or {}
        a0, a1 = b.get("ask0"), b.get("ask1")
        if b.get("decided") is not None:
            win = m.out0 if b["decided"] == 0 else m.out1
            pr = f"решено: {esc(win)} {max(b.get('bid0') or 0, b.get('bid1') or 0):.3f}"
        elif a0 is not None and a1 is not None:
            pr = f"{esc(m.out0)} {a0:.2f} / {esc(m.out1)} {a1:.2f}"
        elif b.get("empty"):
            pr = "стакан пуст"
        elif b:
            pr = "заявки только с одной стороны"
        else:
            pr = "стакан ещё не получен"
        state = " · сигнал был" if m.signaled else ""
        lines.append(f"• {esc(m.label()[:60])}: {pr} (идёт {int((t - m.start) / 60)} мин{esc(_score(m))}){state}")
    if len(playing) > 15:
        lines.append(f"… и ещё {len(playing) - 15}")
    if finished:
        why: dict = {}
        for m in finished:
            why[m.finished_why] = why.get(m.finished_why, 0) + 1
        lines.append(f"\nСыграны — ждём, когда Polymarket объявит итог (обычно до 1–3 ч): {len(finished)} рынков ("
                     + ", ".join(f"{esc(k)} — {v}" for k, v in why.items()) + "). Бумага по ним досчитается сама.")
    ws = sports_ws.STATE
    lines.append(f"\nСчёт (Sports WS): {'на связи' if ws['connected'] else 'нет связи'}, "
                 f"киберспорт-сообщений {ws['esports']}, записано {ws['written']}"
                 + (f"; ошибка: {esc(ws['error'])}" if ws["error"] and not ws["connected"] else ""))
    lines.append(f"Стакан: опросов {live.STATE['polls']}, последний {msk(live.STATE['last_poll'], '%H:%M:%S')}"
                 + (f"; ошибка: {esc(live.STATE['last_error'])}" if live.STATE["last_error"] else ""))
    return "\n".join(lines)


def hist_text() -> str:
    last = storage.kv_get("backfill_last") or {}
    lines = ["📥 <b>История</b>", esc(hist_line())]
    if last:
        lines.append(f"Последняя загрузка: {msk(last.get('finished'))}, {last.get('days')} дн. — "
                     f"{esc(last.get('phase'))}; событий {last.get('events')}, сделки: ок {last.get('ok')}, "
                     f"пусто {last.get('empty')}, ошибок {last.get('err')}.")
    if backfill.STATE["last_error"]:
        lines.append(f"Последняя ошибка: {esc(backfill.STATE['last_error'])}")
    src = backfill.STATE.get("sources") or {}
    if src:
        lines.append("Источники: " + ", ".join(f"{esc(k)} — {v}" for k, v in src.items()))
    gaps = ", ".join(f"{h.split('.')[0]} {g:.2f} с" for h, g in sorted(api._gap.items()))
    lines.append(f"API: запросов {api.calls}, ошибок {api.errors}" + (f"; пауза: {gaps}" if gaps else "") + ".")
    if api.last_error:
        lines.append(f"Последняя ошибка API: {esc(api.last_error)}")
    lines.append("\nЗагрузка идёт от свежих матчей к старым; отчёт можно смотреть в любой момент. "
                 f"Раз в {settings.REFRESH_HOURS} ч бот сам догружает новые матчи.")
    return "\n".join(lines)


def hist_kb() -> InlineKeyboardMarkup:
    return back_kb([[Btn("30 дн", callback_data="hist:30"), Btn("60 дн", callback_data="hist:60"),
                     Btn("120 дн", callback_data="hist:120"), Btn("365 дн", callback_data="hist:365")],
                    [Btn("⏹ Стоп загрузки", callback_data="hist:stop"), Btn("🔄", callback_data="go:hist")]])


def set_text() -> str:
    p = params()
    return "\n".join([
        "⚙️ <b>Правило входа</b> (для отчёта и бумаги)",
        f"Коридор: от {p.lo:.2f} до {p.hi:.2f}",
        f"Подтверждение: цена держится {p.D} с",
        f"Ставка (условная): ${p.stake:g}",
        f"Рынки: {KINDS_TXT.get(runtime_state.get('kinds'), runtime_state.get('kinds'))}",
        f"Игры: {'все' if runtime_state.get('games') == 'all' else runtime_state.get('games')}",
        f"Бумага: {'вкл' if runtime_state.get('paper_on') else 'выкл'}, "
        f"уведомления: {'вкл' if runtime_state.get('paper_notify') else 'выкл'}",
        f"Комиссия {settings.FEE_RATE:g}·p·(1−p), запас к цене {settings.SLIP * 100:.0f}¢ (в отчёте).",
    ])


def _mark(cur, val, text):
    return ("• " + text) if cur == val else text


def set_kb() -> InlineKeyboardMarkup:
    p = params()
    lo = [Btn(_mark(round(p.lo, 2), v, f"от {v:.2f}"), callback_data=f"set:lo:{v}") for v in (0.85, 0.88, 0.90, 0.92)]
    hi = [Btn(_mark(round(p.hi, 2), v, f"до {v:.2f}"), callback_data=f"set:hi:{v}") for v in (0.97, 0.98, 0.99)]
    dd = [Btn(_mark(p.D, v, f"{v} с"), callback_data=f"set:d:{v}") for v in (10, 30, 60, 120)]
    st = [Btn(_mark(int(p.stake), v, f"${v}"), callback_data=f"set:stake:{v}") for v in (50, 100, 200)]
    games = runtime_state.get("games")
    return back_kb([lo, hi, dd, st,
                    [Btn(f"Рынки: {KINDS_TXT.get(runtime_state.get('kinds'), '?')}", callback_data="set:kinds"),
                     Btn(f"Игры: {'все' if games == 'all' else games}", callback_data="set:games")],
                    [Btn(f"🧪 Бумага: {'вкл' if runtime_state.get('paper_on') else 'выкл'}",
                         callback_data="set:paper"),
                     Btn(f"🔔 Уведомл.: {'вкл' if runtime_state.get('paper_notify') else 'выкл'}",
                         callback_data="set:notify")]])


def apply_setting(data: str) -> str:
    parts = data.split(":")
    key = parts[1]
    if key == "lo":
        v = float(parts[2])
        if v >= float(runtime_state.get("band_hi")):
            return "Нижняя граница должна быть ниже верхней"
        runtime_state.set("band_lo", v)
    elif key == "hi":
        v = float(parts[2])
        if v <= float(runtime_state.get("band_lo")):
            return "Верхняя граница должна быть выше нижней"
        runtime_state.set("band_hi", v)
    elif key == "d":
        runtime_state.set("confirm_sec", int(parts[2]))
    elif key == "stake":
        runtime_state.set("stake", float(parts[2]))
    elif key == "kinds":
        cur = runtime_state.get("kinds")
        runtime_state.set("kinds", KINDS_CYCLE[(KINDS_CYCLE.index(cur) + 1) % len(KINDS_CYCLE)]
                          if cur in KINDS_CYCLE else KINDS_CYCLE[0])
    elif key == "games":
        cur = runtime_state.get("games")
        runtime_state.set("games", GAMES_CYCLE[(GAMES_CYCLE.index(cur) + 1) % len(GAMES_CYCLE)]
                          if cur in GAMES_CYCLE else "all")
    elif key == "paper":
        runtime_state.set("paper_on", not runtime_state.get("paper_on"))
    elif key == "notify":
        runtime_state.set("paper_notify", not runtime_state.get("paper_notify"))
    else:
        return "?"
    return "Сохранено"


def exp_kb() -> InlineKeyboardMarkup:
    return back_kb([[Btn("📄 Таблицы: входы, бумага, счёт", callback_data="exp:tables")],
                    [Btn("📦 Сырые цены всех рынков", callback_data="exp:raw")],
                    [Btn("🗄 База целиком", callback_data="exp:db")]])


EXP_TEXT = ("💾 <b>Выгрузка</b>\n"
            "📄 Таблицы — входы по основному правилу со всеми признаками, итоги вариантов (задержка, порог), "
            "рынки, бумажные сделки, счёт, стакан за 3 дня. Это главное, что мне нужно для разбора.\n"
            "📦 Сырые цены — все сделки всех рынков (отдельная база; для новых гипотез).\n"
            "🗄 База — всё сразу, включая стакан живых матчей.\n"
            "Большие файлы приходят частями по 45 МБ — присылай все части.")


# ---------------- отчёт ----------------
def compute_report() -> tuple[list[str], A.Result]:
    res = A.run(params(), kinds=runtime_state.kinds(), game_ok=runtime_state.games_ok)
    return report.build(res), res


async def do_report(chat_id) -> None:
    if _busy["report"]:
        await send(chat_id, "⏳ Отчёт уже считается…")
        return
    _busy["report"] = True
    try:
        c = storage.counts()
        n = c.get("ok_match", 0) + c.get("ok_map", 0)
        if n == 0:
            await send(chat_id, "Истории ещё нет — загрузка идёт («📥 История»). Отчёт появится, когда будут рынки.")
            return
        await send(chat_id, f"⏳ Считаю отчёт по {n} рынкам…")
        t0 = time.time()
        texts, res = await asyncio.to_thread(compute_report)
        for tx in texts:
            await send(chat_id, tx, html=True)
        paths = await asyncio.to_thread(report.write_csvs, res, settings.EXPORT_DIR)
        _last.update(result=res, csv=paths, ts=time.time())
        z = await asyncio.to_thread(_zip_files, paths, "esports_report")
        for p in z:
            await send_doc(chat_id, p, f"Таблицы отчёта ({time.time() - t0:.0f} с счёта). Пришли мне этот файл.")
    except Exception as exc:  # noqa: BLE001 — задача фоновая: ошибку показываем в чате
        log.exception("Отчёт упал")
        await send(chat_id, f"⚠️ Отчёт не посчитался: {type(exc).__name__}: {exc}")
    finally:
        _busy["report"] = False


def _zip_files(paths: list[str], name: str) -> list[str]:
    import zipfile
    d = settings.EXPORT_DIR
    os.makedirs(d, exist_ok=True)
    out = os.path.join(d, f"{name}_{time.strftime('%Y%m%d_%H%M', time.gmtime())}.zip")
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as z:
        for p in paths:
            if os.path.exists(p):
                z.write(p, os.path.basename(p))
    return exporter.split(out)


async def do_export(chat_id, kind: str) -> None:
    if _busy["export"]:
        await send(chat_id, "⏳ Выгрузка уже идёт…")
        return
    _busy["export"] = True
    try:
        await send(chat_id, "⏳ Собираю файл…")
        exporter.cleanup()
        if kind == "tables":
            if not _last["csv"] or not all(os.path.exists(p) for p in _last["csv"]):
                _texts, res = await asyncio.to_thread(compute_report)
                _last["csv"] = await asyncio.to_thread(report.write_csvs, res, settings.EXPORT_DIR)
            files = await asyncio.to_thread(exporter.tables_zip, list(_last["csv"]))
            _last["csv"] = []
        elif kind == "raw":
            files = await asyncio.to_thread(exporter.paths_export)
        else:
            files = await asyncio.to_thread(exporter.db_copy)
        for i, p in enumerate(files, 1):
            cap = f"Часть {i}/{len(files)}" if len(files) > 1 else None
            await send_doc(chat_id, p, cap)
        if len(files) > 1:
            await send(chat_id, "Файл пришёл частями — пришли мне все части как есть, я их склею.")
    except Exception as exc:  # noqa: BLE001
        log.exception("Выгрузка упала")
        await send(chat_id, f"⚠️ Выгрузка не собралась: {type(exc).__name__}: {exc}")
    finally:
        _busy["export"] = False


async def do_diag(chat_id) -> None:
    if _busy["diag"]:
        return
    _busy["diag"] = True
    try:
        from src import diag
        await send(chat_id, "🩺 Проверяю API (≈20 с)…")
        text, path = await diag.build()
        await send(chat_id, text)
        await send_doc(chat_id, path, "Диагностика: пришли этот файл мне — проверю форматы.")
    except Exception as exc:  # noqa: BLE001
        log.exception("Диагностика упала")
        await send(chat_id, f"⚠️ Диагностика не собралась: {type(exc).__name__}: {exc}")
    finally:
        _busy["diag"] = False


# ---------------- обработчики ----------------
def _is_owner(update: Update) -> bool:
    chat = getattr(update, "effective_chat", None)
    try:
        return chat is not None and int(chat.id) == int(str(settings.TELEGRAM_CHAT_ID).strip())
    except (TypeError, ValueError):
        return False


async def _cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not _is_owner(update):
        return
    cmd = (update.message.text or "").split()[0].lstrip("/").split("@")[0].lower()
    chat_id = update.effective_chat.id
    if cmd in ("ping", "hello", "privet"):
        await send(chat_id, "Привет, это я — киберспорт-бот ✅")
    elif cmd == "report":
        asyncio.create_task(do_report(chat_id))
    elif cmd == "paper":
        await send(chat_id, paper_text(), html=True, kb=back_kb())
    elif cmd == "live":
        await send(chat_id, live_text(), html=True, kb=back_kb())
    elif cmd == "history":
        await send(chat_id, hist_text(), html=True, kb=hist_kb())
    elif cmd == "diag":
        asyncio.create_task(do_diag(chat_id))
    elif cmd == "export":
        await send(chat_id, EXP_TEXT, html=True, kb=exp_kb())
    else:
        await send(chat_id, main_text(), html=True, kb=main_kb())


async def _on_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not _is_owner(update):
        return
    qry = update.callback_query
    data = qry.data or ""
    chat_id = update.effective_chat.id
    note = None
    if data.startswith("set:"):
        note = apply_setting(data)
        _last["csv"] = []
        await _edit(qry, set_text(), set_kb())
    elif data.startswith("hist:"):
        arg = data.split(":")[1]
        if arg == "stop":
            backfill.stop()
            note = "Останавливаю загрузку"
        else:
            backfill.request(int(arg))
            note = f"Загрузка за {arg} дн. поставлена" + (" (после текущей)" if backfill.STATE["running"] else "")
        await _edit(qry, hist_text(), hist_kb())
    elif data == "do:report":
        asyncio.create_task(do_report(chat_id))
        note = "Считаю отчёт"
    elif data == "do:diag":
        asyncio.create_task(do_diag(chat_id))
        note = "Проверяю API"
    elif data.startswith("exp:"):
        asyncio.create_task(do_export(chat_id, data.split(":")[1]))
        note = "Готовлю файл"
    elif data == "go:paper":
        await _edit(qry, paper_text(), back_kb([[Btn("За 24 ч", callback_data="go:paper24"),
                                                 Btn("Всё время", callback_data="go:paper")]]))
    elif data == "go:paper24":
        await _edit(qry, paper_text(now() - 86400), back_kb([[Btn("За 24 ч", callback_data="go:paper24"),
                                                              Btn("Всё время", callback_data="go:paper")]]))
    elif data == "go:live":
        await _edit(qry, live_text(), back_kb([[Btn("🔄", callback_data="go:live")]]))
    elif data == "go:hist":
        await _edit(qry, hist_text(), hist_kb())
    elif data == "go:set":
        await _edit(qry, set_text(), set_kb())
    elif data == "go:exp":
        await _edit(qry, EXP_TEXT, exp_kb())
    else:
        await _edit(qry, main_text(), main_kb())
    try:
        await qry.answer(note or "")
    except Exception:  # noqa: BLE001
        pass


async def _edit(qry, text: str, kb) -> None:
    try:
        await qry.edit_message_text(text=_fit(text), reply_markup=kb, parse_mode="HTML")
    except Exception as exc:  # noqa: BLE001 — «message is not modified» и т.п.
        if "not modified" not in str(exc).lower():
            log.warning("edit: %s", exc)


def _fit(text: str, limit: int = 4000) -> str:
    return text if len(text) <= limit else text[:limit - 20] + "\n…(обрезано)"


async def send(chat_id, text: str, html: bool = False, kb=None) -> None:
    if _app is None or not text:
        return
    try:
        await _app.bot.send_message(chat_id=chat_id, text=_fit(text), parse_mode="HTML" if html else None,
                                    reply_markup=kb)
    except Exception as exc:  # noqa: BLE001
        log.warning("send: %s", exc)
        if html:   # вдруг сломалась разметка — шлём без неё
            try:
                await _app.bot.send_message(chat_id=chat_id, text=_fit(text), reply_markup=kb)
            except Exception:  # noqa: BLE001
                pass


async def send_doc(chat_id, path: str, caption: str | None = None) -> None:
    if _app is None:
        return
    try:
        with open(path, "rb") as fh:
            await _app.bot.send_document(chat_id=chat_id, document=fh, filename=os.path.basename(path),
                                         caption=caption, read_timeout=300, write_timeout=300)
    except Exception as exc:  # noqa: BLE001
        log.warning("send_doc: %s", exc)
        await send(chat_id, f"⚠️ Файл не ушёл: {exc}")


async def notify(text: str) -> None:
    if settings.TELEGRAM_CHAT_ID:
        await send(settings.TELEGRAM_CHAT_ID, text, html=True)


async def _on_error(update, context) -> None:
    err = getattr(context, "error", None)
    log.warning("Telegram: ошибка обработки: %s", err, exc_info=err)
    try:
        chat = getattr(update, "effective_chat", None)
        if chat is not None and _is_owner(update):
            await context.bot.send_message(chat_id=chat.id, text=_fit(f"⚠️ Ошибка бота: {err}"))
    except Exception:  # noqa: BLE001
        pass


def build_app() -> Application:
    global _app
    _app = Application.builder().token(settings.TELEGRAM_BOT_TOKEN).build()
    for name in ("start", "menu", "status", "ping", "hello", "report", "paper", "live", "history", "diag",
                 "export"):
        _app.add_handler(CommandHandler(name, _cmd))
    _app.add_handler(CallbackQueryHandler(_on_callback))
    _app.add_error_handler(_on_error)
    return _app


def startup_text() -> str:
    c = storage.counts()
    ok = c.get("ok_match", 0) + c.get("ok_map", 0)
    first = not storage.kv_get("backfill_first_done")
    lines = ["🎮 Киберспорт-бот запущен (исследование: история + бумага, денег не трогает)."]
    if first and settings.AUTO_BACKFILL:
        lines.append(f"Начинаю загрузку истории за {settings.BACKFILL_DAYS} дн. — от свежих матчей к старым. "
                     "Отчёт можно смотреть уже через 10–20 минут, полная загрузка — несколько часов.")
    elif backfill.needs_full_pass():
        lines.append(f"В базе {ok} рынков. Обновил поиск матчей — заново прохожу {settings.BACKFILL_DAYS} дн. "
                     "и догружаю пропущенные (уже загруженные не трогаю).")
    else:
        lines.append(f"В базе {ok} рынков для анализа.")
    lines.append("Меню: /menu · отчёт: /report · проверка связи: /ping")
    return "\n".join(lines)


def daily_text() -> str:
    st = live.paper_stats(now() - 86400)
    lines = ["🗓 <b>Сутки киберспорта (бумага)</b>"]
    for r in st:
        done = r["won"] + r["lost"] + r["void"]
        if done or r["open"] or r["missed"]:
            lines.append(f"{r['rule']} {esc(r['name'])}: {done} сделок, ✅{r['won']} ❌{r['lost']}, "
                         f"упущено {r['missed']}, итог {money(r['pnl'])}")
    if len(lines) == 1:
        lines.append("Сигналов за сутки не было.")
    lines.append(esc(hist_line()))
    return "\n".join(lines)
