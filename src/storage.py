"""
База мейкер-бота (SQLite, data/maker.db).

  bot_settings — настройки из кнопок и служебные отметки;
  mk_windows   — окна, где котировали: страйк, исход, сколько купили по сторонам, итог;
  mk_fills     — тестовые исполнения: цена, объём, очередь, стакан, цена монеты, маркаут, итог;
  mk_orders    — журнал заявок (поставил / переставил / снял / исполнилась) — для разбора;
  mk_guard     — срабатывания 🛡 защиты от рывков.
Без постоянного тома на /app/data база создаётся заново при каждом деплое.
"""
from __future__ import annotations
import json
import os
import sqlite3
import time

from config import settings

DB_WAS_NEW = False
_conn: sqlite3.Connection | None = None

SCHEMA = """
CREATE TABLE IF NOT EXISTS bot_settings (key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS mk_windows (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    asset TEXT NOT NULL, tf TEXT NOT NULL, start_ts INTEGER NOT NULL, end_ts INTEGER, slug TEXT,
    strike REAL, cl_end REAL, outcome TEXT, gamma_outcome TEXT,
    quotes INTEGER DEFAULT 0, moves INTEGER DEFAULT 0, guards INTEGER DEFAULT 0, fills INTEGER DEFAULT 0,
    by_var TEXT, settled_ts INTEGER, path TEXT,
    UNIQUE(asset, tf, start_ts)
);
CREATE INDEX IF NOT EXISTS idx_mkw_start ON mk_windows(start_ts);
CREATE TABLE IF NOT EXISTS mk_fills (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts REAL NOT NULL, variant TEXT, asset TEXT, tf TEXT, start_ts INTEGER, side TEXT, price REAL, shares REAL,
    usd REAL,
    t_left REAL, how TEXT, queue_before REAL, bid REAL, ask REAL, opp_bid REAL, opp_ask REAL,
    cl_price REAL, strike REAL, atr REAL, bn_price REAL, mark5 REAL, mark30 REAL, won INTEGER, pnl REAL
);
CREATE INDEX IF NOT EXISTS idx_mkf_ts ON mk_fills(ts);
CREATE INDEX IF NOT EXISTS idx_mkf_win ON mk_fills(asset, tf, start_ts);
CREATE TABLE IF NOT EXISTS mk_orders (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts REAL, variant TEXT, asset TEXT, tf TEXT, start_ts INTEGER, side TEXT, action TEXT, price REAL,
    size REAL, queue REAL, note TEXT
);
CREATE INDEX IF NOT EXISTS idx_mko_ts ON mk_orders(ts);
CREATE TABLE IF NOT EXISTS mk_guard (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts REAL, asset TEXT, move REAL, atr REAL, source TEXT, until_ts REAL
);
CREATE INDEX IF NOT EXISTS idx_mkg_ts ON mk_guard(ts);
"""

WINDOW_FIELDS = ("end_ts", "slug", "strike", "cl_end", "outcome", "gamma_outcome", "quotes", "moves", "guards",
                 "fills", "by_var", "settled_ts", "path")
FILL_FIELDS = ("ts", "variant", "asset", "tf", "start_ts", "side", "price", "shares", "usd", "t_left", "how", "queue_before",
               "bid", "ask", "opp_bid", "opp_ask", "cl_price", "strike", "atr", "bn_price", "mark5", "mark30",
               "won", "pnl")


def init_db(path: str | None = None) -> None:
    """Открыть (создать) базу. path — для тестов (":memory:")."""
    global _conn, DB_WAS_NEW
    path = path or settings.DB_PATH
    if path != ":memory:":
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        DB_WAS_NEW = not os.path.exists(path)
    else:
        DB_WAS_NEW = True
    _conn = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
    _conn.row_factory = sqlite3.Row
    if path != ":memory:":
        _conn.execute("PRAGMA journal_mode=WAL")
    _conn.executescript(SCHEMA)


def conn() -> sqlite3.Connection:
    if _conn is None:
        init_db()
    return _conn


# ---------------------------------------------------------------- настройки ----

def get_setting(key: str, default=None):
    row = conn().execute("SELECT value FROM bot_settings WHERE key=?", (key,)).fetchone()
    if row is None:
        return default
    try:
        return json.loads(row["value"])
    except (TypeError, ValueError):
        return row["value"]


def set_setting(key: str, value) -> None:
    conn().execute("INSERT INTO bot_settings(key, value) VALUES(?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                   (key, json.dumps(value, ensure_ascii=False)))


# -------------------------------------------------------------------- окна ----

def window_upsert(asset: str, tf: str, start_ts: int, **fields) -> None:
    bad = set(fields) - set(WINDOW_FIELDS)
    if bad:
        raise ValueError(f"нет таких полей окна: {bad}")
    c = conn()
    c.execute("INSERT OR IGNORE INTO mk_windows(asset, tf, start_ts) VALUES(?, ?, ?)", (asset, tf, int(start_ts)))
    if fields:
        cols = ", ".join(f"{k}=?" for k in fields)
        vals = [json.dumps(v, ensure_ascii=False) if k in ("path", "by_var") and not isinstance(v, (str, type(None)))
                else v for k, v in fields.items()]
        c.execute(f"UPDATE mk_windows SET {cols} WHERE asset=? AND tf=? AND start_ts=?",
                  (*vals, asset, tf, int(start_ts)))


def window_get(asset: str, tf: str, start_ts: int) -> dict | None:
    row = conn().execute("SELECT * FROM mk_windows WHERE asset=? AND tf=? AND start_ts=?",
                         (asset, tf, int(start_ts))).fetchone()
    return dict(row) if row else None


def windows_between(t0: float, t1: float) -> list[dict]:
    rows = conn().execute("SELECT * FROM mk_windows WHERE start_ts>=? AND start_ts<? ORDER BY start_ts",
                          (int(t0), int(t1))).fetchall()
    return [dict(r) for r in rows]


def windows_unsettled(end_before: float, limit: int = 50) -> list[dict]:
    rows = conn().execute("SELECT * FROM mk_windows WHERE settled_ts IS NULL AND end_ts IS NOT NULL AND end_ts<=? "
                          "ORDER BY start_ts LIMIT ?", (int(end_before), int(limit))).fetchall()
    return [dict(r) for r in rows]


def windows_to_confirm(end_before: float, end_after: float, limit: int = 8) -> list[dict]:
    """Итог посчитан по Chainlink, а официального исхода (Gamma) ещё нет."""
    rows = conn().execute("SELECT * FROM mk_windows WHERE settled_ts IS NOT NULL AND gamma_outcome IS NULL "
                          "AND fills>0 AND outcome IN ('Up','Down') AND end_ts<=? AND end_ts>=? "
                          "ORDER BY start_ts LIMIT ?", (int(end_before), int(end_after), int(limit))).fetchall()
    return [dict(r) for r in rows]


# ---------------------------------------------------------------- сделки ----

def fill_insert(**fields) -> int:
    bad = set(fields) - set(FILL_FIELDS)
    if bad:
        raise ValueError(f"нет таких полей исполнения: {bad}")
    cols = ", ".join(fields)
    q = ", ".join("?" for _ in fields)
    cur = conn().execute(f"INSERT INTO mk_fills({cols}) VALUES({q})", tuple(fields.values()))
    return int(cur.lastrowid)


def fill_update(fill_id: int, **fields) -> None:
    bad = set(fields) - set(FILL_FIELDS)
    if bad:
        raise ValueError(f"нет таких полей исполнения: {bad}")
    cols = ", ".join(f"{k}=?" for k in fields)
    conn().execute(f"UPDATE mk_fills SET {cols} WHERE id=?", (*fields.values(), int(fill_id)))


def fills_for_window(asset: str, tf: str, start_ts: int) -> list[dict]:
    rows = conn().execute("SELECT * FROM mk_fills WHERE asset=? AND tf=? AND start_ts=? ORDER BY ts",
                          (asset, tf, int(start_ts))).fetchall()
    return [dict(r) for r in rows]


def fills_between(t0: float, t1: float) -> list[dict]:
    rows = conn().execute("SELECT * FROM mk_fills WHERE ts>=? AND ts<? ORDER BY ts", (t0, t1)).fetchall()
    return [dict(r) for r in rows]


# ------------------------------------------------------ журнал и защита ----

def order_event(ts: float, variant: str, asset: str, tf: str, start_ts: int, side: str, action: str,
                price: float | None, size: float | None, queue: float | None = None, note: str = "") -> None:
    conn().execute("INSERT INTO mk_orders(ts, variant, asset, tf, start_ts, side, action, price, size, queue, note) "
                   "VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                   (ts, variant, asset, tf, int(start_ts), side, action, price, size, queue, note))


def guard_event(ts: float, asset: str, move: float, atr: float, source: str, until_ts: float) -> None:
    conn().execute("INSERT INTO mk_guard(ts, asset, move, atr, source, until_ts) VALUES(?,?,?,?,?,?)",
                   (ts, asset, move, atr, source, until_ts))


def guards_between(t0: float, t1: float) -> list[dict]:
    rows = conn().execute("SELECT * FROM mk_guard WHERE ts>=? AND ts<? ORDER BY ts", (t0, t1)).fetchall()
    return [dict(r) for r in rows]


def table_rows(table: str, since_ts: float = 0.0) -> tuple[list[str], list[tuple]]:
    """Для выгрузки: колонки и строки таблицы (по времени ts / start_ts не раньше since_ts)."""
    if table not in ("mk_windows", "mk_fills", "mk_orders", "mk_guard"):
        raise ValueError(table)
    col = "start_ts" if table == "mk_windows" else "ts"
    cur = conn().execute(f"SELECT * FROM {table} WHERE {col}>=? ORDER BY id", (since_ts,))
    cols = [d[0] for d in cur.description]
    return cols, [tuple(r) for r in cur.fetchall()]


def prune(keep_days: int, now: float | None = None) -> None:
    """Старый журнал заявок и путь окон — удалить (сделки и итоги окон храним всегда)."""
    now = time.time() if now is None else now
    edge = now - keep_days * 86400
    c = conn()
    c.execute("DELETE FROM mk_orders WHERE ts<?", (edge,))
    c.execute("UPDATE mk_windows SET path=NULL WHERE start_ts<? AND path IS NOT NULL", (int(edge),))
