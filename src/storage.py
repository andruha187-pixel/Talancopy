"""
SQLite: события, рынки, ценовые пути (сжатые), стакан живых матчей, счёт, бумажные сделки, настройки.

Путь цены рынка хранится одним сжатым блобом: время сделки, цена исхода 0 (сделки по исходу 1 переведены как 1−p),
объём в $ и знак тейкера (+1 — покупали исход 0, −1 — исход 1).
"""
from __future__ import annotations
import json
import os
import sqlite3
import struct
import sys
import threading
import time
import zlib
from array import array

from config import settings

_lock = threading.RLock()
_conn: sqlite3.Connection | None = None
_conn_path = ""

SCHEMA = """
CREATE TABLE IF NOT EXISTS events(
  id TEXT PRIMARY KEY, slug TEXT, title TEXT, game TEXT, league TEXT,
  start_ts INTEGER, end_ts INTEGER, finished_ts INTEGER, closed INTEGER, tags TEXT, source TEXT, updated INTEGER);
CREATE TABLE IF NOT EXISTS markets(
  cid TEXT PRIMARY KEY, mid TEXT, event_id TEXT, slug TEXT, question TEXT, git TEXT, game TEXT, kind TEXT,
  map_no INTEGER, bo INTEGER, smt TEXT, out0 TEXT, out1 TEXT, tok0 TEXT, tok1 TEXT, alt0 TEXT, alt1 TEXT,
  start_ts INTEGER, closed_ts INTEGER, closed INTEGER, pay0 REAL, pay1 REAL, volume REAL, delay INTEGER,
  fee_rate REAL, fee_exp REAL, status TEXT DEFAULT 'new', tries INTEGER DEFAULT 0, n_trades INTEGER,
  err TEXT, fetched INTEGER, updated INTEGER);
CREATE INDEX IF NOT EXISTS ix_markets_status ON markets(status, kind);
CREATE INDEX IF NOT EXISTS ix_markets_event ON markets(event_id);
CREATE TABLE IF NOT EXISTS paths(
  cid TEXT PRIMARY KEY, n INTEGER, first_ts INTEGER, last_ts INTEGER, truncated INTEGER, src TEXT, blob BLOB);
CREATE TABLE IF NOT EXISTS books(
  cid TEXT, ts REAL, b0 REAL, a0 REAL, bs0 REAL, as0 REAL, b1 REAL, a1 REAL, bs1 REAL, as1 REAL, last REAL);
CREATE INDEX IF NOT EXISTS ix_books ON books(cid, ts);
CREATE TABLE IF NOT EXISTS scores(
  ts REAL, game_id TEXT, slug TEXT, league TEXT, status TEXT, score TEXT, period TEXT, elapsed TEXT,
  live INTEGER, ended INTEGER, home TEXT, away TEXT);
CREATE INDEX IF NOT EXISTS ix_scores ON scores(slug, ts);
CREATE TABLE IF NOT EXISTS paper(
  id INTEGER PRIMARY KEY AUTOINCREMENT, rule TEXT, cid TEXT, side INTEGER, team TEXT, title TEXT, game TEXT,
  kind TEXT, t_signal REAL, t_fill REAL, sig_price REAL, price REAL, stake REAL, shares REAL, fee REAL,
  status TEXT, payout REAL, pnl REAL, feats TEXT, settled_ts REAL, note TEXT);
CREATE UNIQUE INDEX IF NOT EXISTS ux_paper ON paper(rule, cid);
CREATE TABLE IF NOT EXISTS kv(k TEXT PRIMARY KEY, v TEXT);
"""

EVENT_COLS = ["id", "slug", "title", "game", "league", "start_ts", "end_ts", "finished_ts", "closed", "tags", "source",
              "tier", "game_id"]
MIGRATIONS = {"events": [("tier", "INTEGER"), ("game_id", "TEXT")]}
MARKET_COLS = ["cid", "mid", "event_id", "slug", "question", "git", "game", "kind", "map_no", "bo", "smt", "out0",
               "out1", "tok0", "tok1", "alt0", "alt1", "start_ts", "closed_ts", "closed", "pay0", "pay1", "volume",
               "delay", "fee_rate", "fee_exp"]


def conn() -> sqlite3.Connection:
    global _conn, _conn_path
    with _lock:
        if _conn is None or _conn_path != settings.DB_PATH:
            if _conn is not None:
                try:
                    _conn.close()
                except Exception:  # noqa: BLE001
                    pass
            d = os.path.dirname(settings.DB_PATH)
            if d:
                os.makedirs(d, exist_ok=True)
            _conn = sqlite3.connect(settings.DB_PATH, check_same_thread=False, timeout=30)
            _conn.row_factory = sqlite3.Row
            _conn.execute("PRAGMA journal_mode=WAL")
            _conn.execute("PRAGMA synchronous=NORMAL")
            _conn_path = settings.DB_PATH
        return _conn


def init_db() -> None:
    with _lock:
        c = conn()
        c.executescript(SCHEMA)
        for table, cols in MIGRATIONS.items():          # база от прошлой версии: добавляем новые колонки
            have = {r["name"] for r in c.execute(f"PRAGMA table_info({table})").fetchall()}
            for name, typ in cols:
                if name not in have:
                    c.execute(f"ALTER TABLE {table} ADD COLUMN {name} {typ}")
        c.commit()


def q(sql: str, args=()) -> list[sqlite3.Row]:
    with _lock:
        return conn().execute(sql, args).fetchall()


def q1(sql: str, args=()):
    with _lock:
        return conn().execute(sql, args).fetchone()


def ex(sql: str, args=()) -> int:
    with _lock:
        c = conn()
        cur = c.execute(sql, args)
        c.commit()
        return cur.rowcount


# ---------- события и рынки ----------
def upsert_event(row: dict) -> None:
    cols = EVENT_COLS + ["updated"]
    vals = [row.get(k) for k in EVENT_COLS] + [int(time.time())]
    upd = ",".join(f"{k}=excluded.{k}" for k in cols if k not in ("id", "source"))
    with _lock:
        c = conn()
        c.execute(f"INSERT INTO events({','.join(cols)}) VALUES({','.join('?' * len(cols))}) "
                  f"ON CONFLICT(id) DO UPDATE SET {upd}", vals)
        c.commit()


def upsert_market(row: dict, want_kinds: tuple = ("match", "map")) -> str:
    """Вставка/обновление рынка. Статус: new — ждёт загрузки сделок; open — ещё не закрыт; skip — не наш тип;
    уже загруженные (ok/empty/err) не трогаем, кроме полей итога. Возвращает итоговый статус."""
    status_new = "skip"
    if row.get("kind") in want_kinds:
        status_new = "new" if (row.get("pay0") is not None and row.get("closed")) else "open"
    with _lock:
        c = conn()
        old = c.execute("SELECT status FROM markets WHERE cid=?", (row["cid"],)).fetchone()
        cols = MARKET_COLS + ["updated"]
        vals = [row.get(k) for k in MARKET_COLS] + [int(time.time())]
        if old is None:
            c.execute(f"INSERT INTO markets({','.join(cols)},status) VALUES({','.join('?' * (len(cols) + 1))})",
                      vals + [status_new])
            st = status_new
        else:
            st = old["status"]
            if st in ("open", "skip") or (st == "new" and status_new != "new"):
                st = status_new
            pairs = [(k, v) for k, v in zip(cols, vals) if k != "cid"]
            upd = ",".join(f"{k}=?" for k, _ in pairs)
            c.execute(f"UPDATE markets SET {upd}, status=? WHERE cid=?", [v for _, v in pairs] + [st, row["cid"]])
        c.commit()
        return st


def set_market_status(cid: str, status: str, n_trades: int | None = None, err: str | None = None) -> None:
    ex("UPDATE markets SET status=?, n_trades=COALESCE(?, n_trades), err=?, fetched=?, tries=tries+1 WHERE cid=?",
       (status, n_trades, (err or "")[:300] or None, int(time.time()), cid))


def market(cid: str):
    return q1("SELECT * FROM markets WHERE cid=?", (cid,))


def markets_todo(kinds: tuple, limit: int = 200) -> list[sqlite3.Row]:
    ph = ",".join("?" * len(kinds))
    return q(f"SELECT * FROM markets WHERE status='new' AND kind IN ({ph}) ORDER BY start_ts DESC LIMIT ?",
             (*kinds, limit))


def retry_errors(max_tries: int = 3) -> int:
    return ex("UPDATE markets SET status='new' WHERE status='err' AND tries < ?", (max_tries,))


def counts() -> dict:
    out = {"events": q1("SELECT COUNT(*) n FROM events")["n"]}
    for r in q("SELECT status, COUNT(*) n FROM markets GROUP BY status"):
        out["m_" + (r["status"] or "?")] = r["n"]
    for r in q("SELECT kind, COUNT(*) n FROM markets WHERE status='ok' GROUP BY kind"):
        out["ok_" + (r["kind"] or "?")] = r["n"]
    for r in q("SELECT game, COUNT(*) n FROM markets WHERE status='ok' GROUP BY game ORDER BY n DESC"):
        out.setdefault("games", {})[r["game"]] = r["n"]
    rr = q1("SELECT MIN(start_ts) a, MAX(start_ts) b FROM markets WHERE status='ok'")
    out["first_ts"], out["last_ts"] = (rr["a"], rr["b"]) if rr else (None, None)
    out["paper"] = q1("SELECT COUNT(*) n FROM paper")["n"]
    # стакан и счёт могут быть миллионами строк — COUNT(*) медленный, берём оценку по rowid
    out["books"] = q1("SELECT COALESCE(MAX(rowid), 0) n FROM books")["n"]
    out["scores"] = q1("SELECT COALESCE(MAX(rowid), 0) n FROM scores")["n"]
    return out


# ---------- ценовые пути ----------
def _le(a: array) -> bytes:
    if sys.byteorder != "little":
        a = array(a.typecode, a)
        a.byteswap()
    return a.tobytes()


def _from_le(typecode: str, raw: bytes) -> array:
    a = array(typecode)
    a.frombytes(raw)
    if sys.byteorder != "little":
        a.byteswap()
    return a


def encode_path(t: list, p: list, u: list, f: list) -> bytes:
    n = len(t)
    dt = array("q", [0] * n)
    prev = 0
    for i, x in enumerate(t):
        dt[i] = int(x) - prev
        prev = int(x)
    pp = array("H", [max(0, min(10000, int(round(x * 10000)))) for x in p])
    uu = array("f", [float(x) for x in u])
    ff = array("b", [1 if x > 0 else (-1 if x < 0 else 0) for x in f])
    raw = struct.pack("<I", n) + _le(dt) + _le(pp) + _le(uu) + _le(ff)
    return zlib.compress(raw, 6)


def decode_path(blob: bytes) -> tuple[list, list, list, list]:
    raw = zlib.decompress(blob)
    n = struct.unpack("<I", raw[:4])[0]
    o = 4
    dt = _from_le("q", raw[o:o + 8 * n]); o += 8 * n
    pp = _from_le("H", raw[o:o + 2 * n]); o += 2 * n
    uu = _from_le("f", raw[o:o + 4 * n]); o += 4 * n
    ff = _from_le("b", raw[o:o + n])
    t, acc = [], 0
    for d in dt:
        acc += d
        t.append(acc)
    return t, [x / 10000.0 for x in pp], list(uu), list(ff)


def save_path(cid: str, t: list, p: list, u: list, f: list, truncated: bool = False, src: str = "trades") -> None:
    blob = encode_path(t, p, u, f)
    ex("INSERT OR REPLACE INTO paths(cid,n,first_ts,last_ts,truncated,src,blob) VALUES(?,?,?,?,?,?,?)",
       (cid, len(t), t[0] if t else None, t[-1] if t else None, 1 if truncated else 0, src, blob))


def load_path(cid: str):
    r = q1("SELECT blob FROM paths WHERE cid=?", (cid,))
    return decode_path(r["blob"]) if r else None


def iter_ok_markets(kinds: tuple = ("match", "map")):
    """(строка рынка, путь) для всех загруженных рынков нужных типов — по одному, чтобы не держать всё в памяти."""
    ph = ",".join("?" * len(kinds))
    rows = q(f"SELECT m.*, e.title AS ev_title, e.league AS league, e.slug AS ev_slug, "
             f"e.finished_ts AS ev_finished, e.tier AS tier FROM markets m "
             f"LEFT JOIN events e ON e.id=m.event_id WHERE m.status='ok' AND m.kind IN ({ph}) ORDER BY m.start_ts",
             kinds)
    for r in rows:
        pr = q1("SELECT blob, truncated FROM paths WHERE cid=?", (r["cid"],))
        if pr is None:
            continue
        yield r, decode_path(pr["blob"]), bool(pr["truncated"])


# ---------- стакан, счёт ----------
def add_books(rows: list[tuple]) -> None:
    if not rows:
        return
    with _lock:
        c = conn()
        c.executemany("INSERT INTO books(cid,ts,b0,a0,bs0,as0,b1,a1,bs1,as1,last) VALUES(?,?,?,?,?,?,?,?,?,?,?)", rows)
        c.commit()


def add_score(row: dict) -> None:
    ex("INSERT INTO scores(ts,game_id,slug,league,status,score,period,elapsed,live,ended,home,away) "
       "VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
       (row.get("ts"), row.get("game_id"), row.get("slug"), row.get("league"), row.get("status"), row.get("score"),
        row.get("period"), row.get("elapsed"), row.get("live"), row.get("ended"), row.get("home"), row.get("away")))


def prune(books_days: int) -> None:
    cut = time.time() - books_days * 86400
    ex("DELETE FROM books WHERE ts < ?", (cut,))
    ex("DELETE FROM scores WHERE ts < ?", (cut,))


# ---------- настройки ----------
def kv_get(k: str, default=None):
    r = q1("SELECT v FROM kv WHERE k=?", (k,))
    if r is None:
        return default
    try:
        return json.loads(r["v"])
    except ValueError:
        return default


def kv_set(k: str, v) -> None:
    ex("INSERT INTO kv(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v", (k, json.dumps(v)))
