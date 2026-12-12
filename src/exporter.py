"""
Выгрузки для разбора: таблицы (входы по правилам, рынки, бумага, счёт, свежий стакан), сырые пути цен, копия базы.
Telegram принимает файлы до 50 МБ — большое режем на части по 45 МБ (склеить: cat файл.zip.0* > файл.zip).
"""
from __future__ import annotations
import csv
import os
import sqlite3
import time
import zipfile

from config import settings
from src import storage

PART = 45 * 1024 * 1024


def _dir() -> str:
    os.makedirs(settings.EXPORT_DIR, exist_ok=True)
    return settings.EXPORT_DIR


def _stamp() -> str:
    return time.strftime("%Y%m%d_%H%M", time.gmtime())


def split(path: str) -> list[str]:
    size = os.path.getsize(path)
    if size <= PART:
        return [path]
    parts = []
    with open(path, "rb") as fh:
        k = 1
        while True:
            chunk = fh.read(PART)
            if not chunk:
                break
            p = f"{path}.{k:03d}"
            with open(p, "wb") as out:
                out.write(chunk)
            parts.append(p)
            k += 1
    os.remove(path)
    return parts


def _table_csv(path: str, sql: str, args=()) -> int:
    rows = storage.q(sql, args)
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        if rows:
            w.writerow(rows[0].keys())
        for r in rows:
            w.writerow(list(r))
    return len(rows)


def tables_zip(extra_files: list[str] | None = None, books_days: float = 3.0) -> list[str]:
    d = _dir()
    st = _stamp()
    tmp = []
    p = os.path.join(d, f"paper_{st}.csv")
    _table_csv(p, "SELECT * FROM paper ORDER BY t_signal")
    tmp.append(p)
    p = os.path.join(d, f"scores_{st}.csv")
    _table_csv(p, "SELECT * FROM scores WHERE ts>=? ORDER BY ts", (time.time() - 14 * 86400,))
    tmp.append(p)
    p = os.path.join(d, f"books_{st}.csv")
    _table_csv(p, "SELECT * FROM books WHERE ts>=? ORDER BY cid, ts", (time.time() - books_days * 86400,))
    tmp.append(p)
    p = os.path.join(d, f"live_markets_{st}.csv")
    _table_csv(p, "SELECT cid, mid, event_id, question, game, kind, map_no, bo, out0, out1, start_ts, closed, pay0, "
                  "pay1, delay, status FROM markets WHERE cid IN (SELECT DISTINCT cid FROM books) "
                  "OR cid IN (SELECT cid FROM paper)")
    tmp.append(p)
    files = tmp + list(extra_files or [])
    out = os.path.join(d, f"esports_tables_{st}.zip")
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as z:
        for f in files:
            if os.path.exists(f):
                z.write(f, os.path.basename(f))
    for f in files:
        try:
            os.remove(f)
        except OSError:
            pass
    return split(out)


def paths_export() -> list[str]:
    """Все пути цен (сжатые блобы, как в базе) + события и рынки — отдельной маленькой базой SQLite.
    Сделок десятки миллионов: в CSV это гигабайты, а так — в разы меньше."""
    d = _dir()
    dst = os.path.join(d, f"esports_raw_{_stamp()}.db")
    if os.path.exists(dst):
        os.remove(dst)
    with storage._lock:
        c = storage.conn()
        c.commit()
        c.execute("ATTACH DATABASE ? AS raw", (dst,))
        try:
            for tbl in ("events", "markets", "paths"):
                c.execute(f"CREATE TABLE raw.{tbl} AS SELECT * FROM main.{tbl}")
            c.commit()
        finally:
            c.execute("DETACH DATABASE raw")
    z = dst + ".zip"
    with zipfile.ZipFile(z, "w", zipfile.ZIP_DEFLATED) as zz:
        zz.write(dst, os.path.basename(dst))
    os.remove(dst)
    return split(z)


def db_copy() -> list[str]:
    d = _dir()
    dst = os.path.join(d, f"esports_db_{_stamp()}.db")
    src = storage.conn()
    with storage._lock:
        bk = sqlite3.connect(dst)
        src.backup(bk)
        bk.close()
    z = dst + ".zip"
    with zipfile.ZipFile(z, "w", zipfile.ZIP_DEFLATED) as zz:
        zz.write(dst, os.path.basename(dst))
    os.remove(dst)
    return split(z)


def cleanup(max_age_h: float = 24.0) -> None:
    d = _dir()
    cut = time.time() - max_age_h * 3600
    for f in os.listdir(d):
        p = os.path.join(d, f)
        try:
            if os.path.isfile(p) and os.path.getmtime(p) < cut:
                os.remove(p)
        except OSError:
            pass
