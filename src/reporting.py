"""
📤 Файлы и итог за сутки.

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
