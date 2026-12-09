"""
📤 Файлы и итог за сутки.

v8.0 — 🔎 сканер кошельков: кнопка 📤 Файлы шлёт wallets_….zip (send_scan_files), 📄 в карточке кошелька —
wallet_….zip (send_wallet_file); что в них — README.txt внутри архива. Выгрузка мейкера (build_files) осталась
для старой базы, из меню её больше не вызывают.

Кнопка 📤 Файлы — всё из базы одним zip (путь окон — за последние 7 дней):
  fills.csv    — тестовые исполнения: цена, объём, очередь перед нами, стакан обеих сторон,
                 цена Chainlink и Binance, страйк, ATR, маркаут через 5 и 30 с, исход и итог;
  windows.csv  — окна: страйк, исход (Chainlink и официальный), сколько раз ставили и
                 переставляли заявки, срабатывания защиты, купленное по сторонам, итог;
  paths.csv    — путь окна каждые REC_STEP_SEC секунд: [секунд до конца, bid Up, ask Up, bid Down,
                 ask Down, объём bid Up, объём ask Up, Chainlink, Binance, ATR, наша заявка Up, наша Down];
  orders.csv   — заявки, снятые 🛡 защитой (обычные постановки и перестановки — счётчиками в windows.csv), и
                 🔫 выстрелы снайперов T/U/V (action snipe: попал / мимо, рывок, задержка, цена до и после) —
                 за последние ORDERS_DAYS дня (выстрелов ~2 тыс. в час);
  guard.csv    — срабатывания 🛡 защиты;
  live.csv     — 💰 журнал реальных заявок: поставил / снял / исполнилась / отказ биржи / ошибка / вкл-выкл;
  redeem.csv   — погашение выигрыша по окнам;
  race.csv     — 🏁 гонка потоков: на каждом рывке BTC — через сколько мс после первого его принёс каждый поток
                 (спот и фьючерсы Binance — сделки и лучшая цена, Coinbase, стакан Polymarket);
  speed.csv    — ⏱ где наша секунда (v7.1): опоздание бота, стакана Polymarket, сделок Binance и части пробных
                 заявок / выстрелов — на рывке и спокойно (замеров, 10%, медиана, 90%, максимум, мс);
  sp_markets.csv, sp_snap.csv, sp_trades.csv, sp_events.csv, sp_ticks.csv — 🏟 спорт (v7.2): рынки идущих матчей
                 (задержка тейкера, шаг, объём), снимки стакана обоих исходов, сделки, перемены счёта / периода,
                 🎯 каждое изменение лучших цен за минуту до и полторы после смены счёта
                 (всё, кроме рынков, — за последние SPORT_EXPORT_DAYS дня).
Раз в сутки (REPORT_HOUR:05 по REPORT_TZ) — сообщение с итогом прошедших суток.
"""
from __future__ import annotations
import asyncio
import csv
import io
import json
import logging
import os
import time
import zipfile
from datetime import datetime

from config import settings
from src import speed, stats, storage

log = logging.getLogger("reporting")

_LAST_DAY_KEY = "last_day_report"


PATH_DAYS = 7          # путь окон в выгрузке — за последние N дней (в базе — KEEP_DAYS)
ORDERS_DAYS = 3        # журнал заявок и выстрелов в выгрузке — за последние N дней


def _write(z: zipfile.ZipFile, name: str, cur) -> int:
    """Таблицу — в zip построчно (без сборки всего CSV в памяти). Возвращает число строк."""
    n = 0
    with z.open(name, "w", force_zip64=True) as raw:
        w = io.TextIOWrapper(raw, encoding="utf-8", newline="")
        cw = csv.writer(w)
        cw.writerow([d[0] for d in cur.description])
        for row in cur:
            cw.writerow(tuple(row))
            n += 1
        w.flush()
        w.detach()
    return n


def build_files(now: float | None = None) -> list[str]:
    """Собрать zip со всеми таблицами. Возвращает пути файлов (обычно один)."""
    now = time.time() if now is None else now
    os.makedirs(settings.REPORTS_DIR, exist_ok=True)
    stamp = datetime.fromtimestamp(now, stats.tz()).strftime("%Y%m%d-%H%M")
    path = os.path.join(settings.REPORTS_DIR, f"maker_{stamp}.zip")
    c = storage.conn()
    wcols = [r[1] for r in c.execute("PRAGMA table_info(mk_windows)").fetchall() if r[1] != "path"]
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED, compresslevel=6) as z:
        _write(z, "fills.csv", c.execute("SELECT * FROM mk_fills ORDER BY id"))
        _write(z, "windows.csv", c.execute(f"SELECT {', '.join(wcols)} FROM mk_windows ORDER BY start_ts"))
        _write(z, "paths.csv", c.execute("SELECT asset, tf, start_ts, path FROM mk_windows WHERE path IS NOT NULL "
                                         "AND start_ts>=? ORDER BY start_ts", (int(now - PATH_DAYS * 86400),)))
        _write(z, "orders.csv", c.execute("SELECT * FROM mk_orders WHERE ts>=? ORDER BY id",
                                          (now - ORDERS_DAYS * 86400,)))
        _write(z, "guard.csv", c.execute("SELECT * FROM mk_guard ORDER BY id"))
        _write(z, "live.csv", c.execute("SELECT * FROM mk_live ORDER BY id"))
        _write(z, "redeem.csv", c.execute("SELECT * FROM mk_redeem ORDER BY ts"))
        _write(z, "race.csv", c.execute("SELECT * FROM mk_race ORDER BY id"))
        sp_edge = now - float(settings.SPORT_EXPORT_DAYS) * 86400
        _write(z, "sp_markets.csv", c.execute("SELECT * FROM sp_markets ORDER BY ts"))
        _write(z, "sp_snap.csv", c.execute("SELECT * FROM sp_snap WHERE ts>=? ORDER BY ts", (sp_edge,)))
        _write(z, "sp_trades.csv", c.execute("SELECT * FROM sp_trades WHERE ts>=? ORDER BY ts", (sp_edge,)))
        _write(z, "sp_events.csv", c.execute("SELECT * FROM sp_events WHERE ts>=? ORDER BY ts", (sp_edge,)))
        _write(z, "sp_ticks.csv", c.execute("SELECT * FROM sp_ticks WHERE ts>=? ORDER BY ts", (sp_edge,)))
        with z.open("speed.csv", "w") as raw:
            w = io.TextIOWrapper(raw, encoding="utf-8", newline="")
            cw = csv.writer(w)
            cw.writerow(["what", "when", "n", "p10_ms", "p50_ms", "p90_ms", "max_ms"])
            cw.writerows(speed.table())
            w.flush()
            w.detach()
    return [path]


async def send_files(send_document) -> int:
    """📤 Файлы: собрать и отправить. send_document(path, caption). Возвращает число файлов."""
    paths = await asyncio.get_running_loop().run_in_executor(None, build_files)
    for i, p in enumerate(paths, 1):
        cap = "🧪 Мейкер: исполнения, окна, путь цены, срабатывания защиты" + (f" (часть {i}/{len(paths)})" if len(paths) > 1 else "")
        await send_document(p, cap)
        try:
            os.remove(p)
        except OSError:
            pass
    return len(paths)


async def daily_loop(notify) -> None:
    """Раз в сутки — итог прошедших суток; заодно чистим старый журнал заявок и пути."""
    while True:
        await asyncio.sleep(60)
        if settings.REPORT_HOUR < 0:
            continue
        now = time.time()
        local = datetime.fromtimestamp(now, stats.tz())
        if local.hour != settings.REPORT_HOUR or local.minute < 5:
            continue
        day = local.strftime("%Y-%m-%d")
        if storage.get_setting(_LAST_DAY_KEY) == day:
            continue
        storage.set_setting(_LAST_DAY_KEY, day)
        try:
            await notify(stats.day_report_text(now))
        except Exception as exc:  # noqa: BLE001
            log.warning("Итог за сутки не ушёл: %s", exc)
        try:
            storage.prune(settings.KEEP_DAYS, now)
        except Exception as exc:  # noqa: BLE001
            log.warning("Чистка базы: %s", exc)


# ------------------------------------------------------------ 🔎 сканер кошельков (v8.0) ----

SCAN_README = """Сканер кошельков — что в архиве (время везде — секунды Unix, UTC; деньги — $):
strategies.csv — оценка стратегий (кошелёк × таймфрейм) за SCAN_DAYS дней по сделкам тейкером: n — рынков, pnl — итог
  с комиссией, cost — вложено, roi — %, winrate — % рынков в плюсе, t — проверка на везение, good_days — % дней в
  плюсе, dd — просадка в % прибыли, pnl_h1 / pnl_h2 — первая и вторая половина, both_share — % рынков с обеими
  сторонами, sold_share — % рынков, где продавал до конца, passed — прошёл отбор, why — что не так, name — имя.
passports.csv — паспорта (все сделки кошелька за PROFILE_DAYS дней, и лимитки): tf — главный таймфрейм, maker — %
  объёма лимитками, up — % входов в Up, t10/t50/t90 — за сколько секунд до конца входит, p10/p50/p90 — цена входа,
  fav — % входов на фаворита, lead — % входов на ведущую сторону, d* — отрыв цены Binance от страйка в % (плюс —
  купленная сторона выигрывает), a* — то же в ATR (14 минутных свечей), m60/m300 — ход Binance за 1 и 5 мин до входа
  (плюс — в сторону покупки), hold — % держит до конца, both — % с обеими сторонами, martingale — ставка после
  проигрыша / после выигрыша, rule — правило для повтора, full — дочитал ли все сделки.
entries.csv — входы разобранных кошельков: по рынку первый вход (время, t_left, сторона, цена), вложено, итог,
  доля лимиток, обе стороны, продавал ли, покупок, обстановка (dist_pct, dist_atr, mom60, mom300).
trades.csv — сырые сделки ⭐ и разобранных по кнопке: роль (taker / maker), обстановка на покупках.
wallet_days.csv — итоги по дням (день = Unix-время / 86400), таймфреймам и монетам для прошедших отбор и 300 самых
  прибыльных из оценки: n, pnl, pnl2 (сумма квадратов — для разброса), cost, wins, fee, fills, both_, sold.
markets.csv — рынки: монета, таймфрейм, начало и конец окна, какой исход Up (up_idx), кто выиграл (winner), статус
  разбора, сколько сделок и кошельков, оборот, дочитаны ли сделки до конца.
watchlist.csv — кого наблюдаем.
"""


def _write_rows(z: zipfile.ZipFile, name: str, header: list, rows) -> int:
    n = 0
    with z.open(name, "w", force_zip64=True) as raw:
        w = io.TextIOWrapper(raw, encoding="utf-8", newline="")
        cw = csv.writer(w)
        cw.writerow(header)
        for row in rows:
            cw.writerow(row)
            n += 1
        w.flush()
        w.detach()
    return n


PASSPORT_COLS = ("tf", "markets", "all_markets", "pnl", "cost", "winrate", "maker", "up", "t10", "t50", "t90", "p10",
                 "p50", "p90", "fav", "lead", "ctx", "d10", "d50", "d90", "a10", "a50", "a90", "m60", "m300", "hold",
                 "both", "buys", "stake", "martingale", "hours", "coins", "by_tf", "tags", "rule", "full", "cut",
                 "fills", "days")


def _cell(v):
    return json.dumps(v, ensure_ascii=False) if isinstance(v, (dict, list, tuple)) else v


def _passport_rows(c, wallet: str | None = None):
    q = "SELECT p.wallet, p.ts, p.data, n.name FROM wx_prof p LEFT JOIN wx_names n ON n.wallet=p.wallet"
    args: tuple = ()
    if wallet:
        q += " WHERE p.wallet=?"
        args = (wallet,)
    for r in c.execute(q + " ORDER BY p.ts DESC", args).fetchall():
        try:
            d = json.loads(r["data"])
        except (TypeError, ValueError):
            d = {}
        yield [r["wallet"], r["name"], round(float(r["ts"] or 0))] + [_cell(d.get(k)) for k in PASSPORT_COLS]


def _stamp(now: float) -> str:
    return datetime.fromtimestamp(now, stats.tz()).strftime("%Y%m%d-%H%M")


def build_scan_files(now: float | None = None) -> list[str]:
    """📤 сканера: оценка, паспорта, входы, сырые сделки, итоги по дням, рынки — одним zip."""
    now = time.time() if now is None else now
    os.makedirs(settings.REPORTS_DIR, exist_ok=True)
    path = os.path.join(settings.REPORTS_DIR, f"wallets_{_stamp(now)}.zip")
    c = storage.conn()
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED, compresslevel=6) as z:
        z.writestr("README.txt", SCAN_README)
        _write(z, "strategies.csv", c.execute(
            "SELECT s.*, n.name FROM wx_strat s LEFT JOIN wx_names n ON n.wallet=s.wallet "
            "ORDER BY s.passed DESC, s.t DESC"))
        _write_rows(z, "passports.csv", ["wallet", "name", "ts"] + list(PASSPORT_COLS), _passport_rows(c))
        _write(z, "entries.csv", c.execute("SELECT * FROM wx_entries ORDER BY wallet, first_ts"))
        _write(z, "trades.csv", c.execute("SELECT * FROM wx_trades ORDER BY wallet, ts"))
        _write(z, "wallet_days.csv", c.execute(
            "SELECT * FROM wx_wd WHERE wallet IN (SELECT wallet FROM wx_strat WHERE passed=1 UNION "
            "SELECT wallet FROM (SELECT wallet FROM wx_strat ORDER BY pnl DESC LIMIT 300)) ORDER BY wallet, day"))
        _write(z, "markets.csv", c.execute("SELECT * FROM wx_markets ORDER BY end"))
        _write(z, "watchlist.csv", c.execute("SELECT * FROM wx_watch ORDER BY added"))
    return [path]


async def send_scan_files(send_document) -> int:
    paths = await asyncio.get_running_loop().run_in_executor(None, build_scan_files)
    for i, p in enumerate(paths, 1):
        cap = "🔎 Сканер кошельков: оценка, паспорта, входы, сделки" + (
            f" (часть {i}/{len(paths)})" if len(paths) > 1 else "")
        await send_document(p, cap)
        try:
            os.remove(p)
        except OSError:
            pass
    return len(paths)


def build_wallet_file(wallet: str, now: float | None = None) -> str | None:
    """📄 один кошелёк: паспорт, оценка, входы, сырые сделки, итоги по дням. Нечего выгружать — None."""
    now = time.time() if now is None else now
    c = storage.conn()
    have = sum(c.execute(f"SELECT COUNT(*) FROM {t} WHERE wallet=?", (wallet,)).fetchone()[0]
               for t in ("wx_entries", "wx_trades", "wx_strat", "wx_wd"))
    if not have:
        return None
    os.makedirs(settings.REPORTS_DIR, exist_ok=True)
    path = os.path.join(settings.REPORTS_DIR, f"wallet_{wallet[:10]}_{_stamp(now)}.zip")
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED, compresslevel=6) as z:
        z.writestr("README.txt", SCAN_README)
        _write_rows(z, "passport.csv", ["wallet", "name", "ts"] + list(PASSPORT_COLS), _passport_rows(c, wallet))
        _write(z, "strategies.csv", c.execute("SELECT * FROM wx_strat WHERE wallet=? ORDER BY tf", (wallet,)))
        _write(z, "entries.csv", c.execute("SELECT * FROM wx_entries WHERE wallet=? ORDER BY first_ts", (wallet,)))
        _write(z, "trades.csv", c.execute("SELECT * FROM wx_trades WHERE wallet=? ORDER BY ts", (wallet,)))
        _write(z, "wallet_days.csv", c.execute("SELECT * FROM wx_wd WHERE wallet=? ORDER BY day, tf, coin",
                                               (wallet,)))
    return path


async def send_wallet_file(wallet: str, send_document) -> int:
    path = await asyncio.get_running_loop().run_in_executor(None, build_wallet_file, wallet)
    if not path:
        return 0
    await send_document(path, f"👛 {wallet}: паспорт, входы, сделки")
    try:
        os.remove(path)
    except OSError:
        pass
    return 1
