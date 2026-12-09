"""
База мейкер-бота (SQLite, data/maker.db).

  bot_settings — настройки из кнопок и служебные отметки;
  mk_windows   — окна, где котировали: страйк, исход, сколько купили по сторонам, итог;
  mk_fills     — тестовые исполнения: цена, объём, очередь, стакан, цена монеты, маркаут, итог;
  mk_orders    — журнал заявок (поставил / переставил / снял / исполнилась) — для разбора;
  mk_guard     — срабатывания 🛡 защиты от рывков;
  sp_*         — 🏟 спорт, шаг 1 (v7.2): рынки идущих матчей, снимки стакана, сделки, события счёта,
                 🎯 изменения стакана вокруг смены счёта (sp_ticks).
  wx_*         — 🔎 сканер кошельков (v8.0): рынки Up/Down и их итог (wx_markets), какие часы просмотрены
                 (wx_slices), итоги кошельков по дням, таймфреймам и монетам (wx_wd), оценка стратегий (wx_strat),
                 паспорта (wx_prof) и входы разобранных кошельков (wx_entries), ⭐ наблюдение (wx_watch, wx_trades).
Без постоянного тома на /app/data база создаётся заново при каждом деплое.
"""
from __future__ import annotations
import json
import os
import sqlite3
import time

from config import settings

DB_WAS_NEW = False
DB_PATH_USED = ""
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
    cl_price REAL, strike REAL, atr REAL, bn_price REAL, mark5 REAL, mark30 REAL, won INTEGER, pnl REAL,
    imb REAL, bn_mv1 REAL, bn_mv3 REAL, trig REAL, lat REAL, ask0 REAL
);
CREATE INDEX IF NOT EXISTS idx_mkf_ts ON mk_fills(ts);
CREATE INDEX IF NOT EXISTS idx_mkf_win ON mk_fills(asset, tf, start_ts);
CREATE INDEX IF NOT EXISTS idx_mkf_var_ts ON mk_fills(variant, ts);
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
CREATE TABLE IF NOT EXISTS mk_live (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts REAL, kind TEXT, slug TEXT, side TEXT, order_id TEXT, price REAL, size REAL, note TEXT
);
CREATE INDEX IF NOT EXISTS idx_mkl_ts ON mk_live(ts);
CREATE TABLE IF NOT EXISTS mk_redeem (
    slug TEXT PRIMARY KEY, condition_id TEXT, status TEXT, tries INTEGER DEFAULT 0, ts REAL, note TEXT
);
CREATE TABLE IF NOT EXISTS mk_race (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts REAL, tier TEXT, dir INTEGER, first TEXT,
    spot REAL, spot_bt REAL, fut REAL, fut_bt REAL, cb REAL, pm REAL, dur REAL
);
CREATE INDEX IF NOT EXISTS idx_mkr_ts ON mk_race(ts);
CREATE TABLE IF NOT EXISTS sp_markets (
    id TEXT PRIMARY KEY, ts REAL, game TEXT, league TEXT, question TEXT, mtype TEXT, outcomes TEXT,
    tok_a TEXT, tok_b TEXT, delay_ms REAL, sec_delay REAL, tick REAL, volume REAL, liquidity REAL, start TEXT
);
CREATE TABLE IF NOT EXISTS sp_snap (
    ts REAL, mid TEXT, bid_a REAL, ask_a REAL, bid_b REAL, ask_b REAL,
    bsz_a REAL, asz_a REAL, bsz_b REAL, asz_b REAL, age_ms REAL
);
CREATE INDEX IF NOT EXISTS idx_sps_ts ON sp_snap(ts);
CREATE TABLE IF NOT EXISTS sp_trades (
    ts REAL, mid TEXT, outcome INTEGER, price REAL, size REAL, side TEXT, server_ms INTEGER
);
CREATE INDEX IF NOT EXISTS idx_spt_ts ON sp_trades(ts);
CREATE TABLE IF NOT EXISTS sp_events (
    ts REAL, game TEXT, league TEXT, status TEXT, live INTEGER, ended INTEGER, score TEXT, period TEXT,
    elapsed TEXT
);
CREATE INDEX IF NOT EXISTS idx_spe_ts ON sp_events(ts);
CREATE TABLE IF NOT EXISTS sp_ticks (
    ts REAL, mid TEXT, bid REAL, ask REAL, bsz REAL, asz REAL, server_ms INTEGER
);
CREATE INDEX IF NOT EXISTS idx_spk_ts ON sp_ticks(ts);
CREATE TABLE IF NOT EXISTS wx_markets (
    cid TEXT PRIMARY KEY, slug TEXT, coin TEXT, tf TEXT, start INTEGER, end INTEGER, up_idx INTEGER,
    winner INTEGER, status TEXT, rows INTEGER, wallets INTEGER, volume REAL, complete INTEGER, ts REAL
);
CREATE INDEX IF NOT EXISTS idx_wxm_status ON wx_markets(status, end);
CREATE INDEX IF NOT EXISTS idx_wxm_end ON wx_markets(end);
CREATE TABLE IF NOT EXISTS wx_slices (t0 INTEGER PRIMARY KEY, status TEXT, found INTEGER, ts REAL);
CREATE TABLE IF NOT EXISTS wx_wd (
    wallet TEXT NOT NULL, day INTEGER NOT NULL, tf TEXT NOT NULL, coin TEXT NOT NULL,
    n INTEGER, pnl REAL, pnl2 REAL, cost REAL, wins INTEGER, fee REAL, fills INTEGER, both_ INTEGER, sold INTEGER,
    PRIMARY KEY (wallet, day, tf, coin)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS wx_names (wallet TEXT PRIMARY KEY, name TEXT, pseudonym TEXT, ts REAL);
CREATE TABLE IF NOT EXISTS wx_strat (
    wallet TEXT, tf TEXT, n INTEGER, pnl REAL, cost REAL, roi REAL, winrate REAL, t REAL, days INTEGER,
    good_days REAL, dd REAL, pnl_h1 REAL, pnl_h2 REAL, avg_cost REAL, both_share REAL, sold_share REAL,
    coins TEXT, passed INTEGER, why TEXT, rank INTEGER, ts REAL, PRIMARY KEY (wallet, tf)
);
CREATE TABLE IF NOT EXISTS wx_prof (wallet TEXT PRIMARY KEY, ts REAL, data TEXT);
CREATE TABLE IF NOT EXISTS wx_entries (
    wallet TEXT, cid TEXT, slug TEXT, coin TEXT, tf TEXT, start INTEGER, end INTEGER, first_ts INTEGER,
    t_left REAL, side TEXT, price REAL, cost REAL, pnl REAL, win INTEGER, maker_share REAL, both_ INTEGER,
    sold INTEGER, buys INTEGER, dist_pct REAL, dist_atr REAL, mom60 REAL, mom300 REAL, PRIMARY KEY (wallet, cid)
);
CREATE TABLE IF NOT EXISTS wx_watch (wallet TEXT PRIMARY KEY, added REAL, notify INTEGER DEFAULT 0,
                                     last_ts INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS wx_trades (
    wallet TEXT, ts INTEGER, cid TEXT, slug TEXT, coin TEXT, tf TEXT, t_left REAL, outcome TEXT, side TEXT,
    price REAL, size REAL, role TEXT, tx TEXT, dist_pct REAL, dist_atr REAL, mom60 REAL,
    UNIQUE (wallet, tx, cid, outcome, side, size, price)
);
CREATE INDEX IF NOT EXISTS idx_wxt_ts ON wx_trades(ts);
"""

RACE_FEEDS = ("spot", "spot_bt", "fut", "fut_bt", "cb", "pm")

WINDOW_FIELDS = ("end_ts", "slug", "strike", "cl_end", "outcome", "gamma_outcome", "quotes", "moves", "guards",
                 "fills", "by_var", "settled_ts", "path", "fast_guards")
FILL_FIELDS = ("ts", "variant", "asset", "tf", "start_ts", "side", "price", "shares", "usd", "t_left", "how", "queue_before",
               "bid", "ask", "opp_bid", "opp_ask", "cl_price", "strike", "atr", "bn_price", "mark5", "mark30",
               "won", "pnl", "imb", "bn_mv1", "bn_mv3", "trig", "lat", "ask0")
# Колонки, добавленные после первых версий: база на постоянном томе получает их при старте
# trig / lat / ask0 (v6.9) — у покупок снайпера: рывок в ATR, задержка выстрела, цена продажи в момент решения
ADDED_COLUMNS = {"mk_fills": (("imb", "REAL"), ("bn_mv1", "REAL"), ("bn_mv3", "REAL"), ("trig", "REAL"),
                              ("lat", "REAL"), ("ask0", "REAL")),
                 "mk_windows": (("fast_guards", "INTEGER DEFAULT 0"),)}


def init_db(path: str | None = None) -> None:
    """Открыть (создать) базу. path — для тестов (":memory:")."""
    global _conn, DB_WAS_NEW, DB_PATH_USED
    path = path or settings.DB_PATH
    DB_PATH_USED = path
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
    for table, cols in ADDED_COLUMNS.items():
        have = {r[1] for r in _conn.execute(f"PRAGMA table_info({table})").fetchall()}
        for name, typ in cols:
            if name not in have:
                _conn.execute(f"ALTER TABLE {table} ADD COLUMN {name} {typ}")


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


def variant_pnl_since(variant: str, t0: float) -> float:
    """Итог закрытых исполнений варианта с момента t0 — одним запросом (без выгрузки всех исполнений)."""
    r = conn().execute("SELECT COALESCE(SUM(pnl), 0) FROM mk_fills WHERE variant=? AND ts>=? AND pnl IS NOT NULL",
                       (variant, t0)).fetchone()
    return float(r[0] or 0.0)


def variant_won_shares_since(variant: str, t0: float) -> float:
    r = conn().execute("SELECT COALESCE(SUM(shares), 0) FROM mk_fills WHERE variant=? AND ts>=? AND won=1",
                       (variant, t0)).fetchone()
    return float(r[0] or 0.0)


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


def live_event(ts: float, kind: str, slug: str = "", side: str = "", order_id: str = "", price=None, size=None,
               note: str = "") -> None:
    """💰 Журнал реальных заявок: поставил / снял / исполнилась / отказ биржи / ошибка / вкл-выкл."""
    conn().execute("INSERT INTO mk_live(ts, kind, slug, side, order_id, price, size, note) VALUES(?,?,?,?,?,?,?,?)",
                   (ts, kind, slug, side, order_id, price, size, note[:500]))


def fills_since(t0: float, asset: str = "btc", tf: str = "5m") -> list[dict]:
    rows = conn().execute("SELECT variant, ts, side, mark30 FROM mk_fills WHERE ts>=? AND asset=? AND tf=? ORDER BY ts",
                          (t0, asset, tf)).fetchall()
    return [dict(r) for r in rows]


def race_since(t0: float) -> list[dict]:
    rows = conn().execute("SELECT * FROM mk_race WHERE ts>=? ORDER BY ts", (t0,)).fetchall()
    return [dict(r) for r in rows]


def race_episode(ts: float, tier: str, sign: int, first: str, at_ms: dict, dur: float) -> None:
    """🏁 Эпизод гонки потоков: через сколько мс от первого сработал каждый поток (NULL — не сработал)."""
    conn().execute(f"INSERT INTO mk_race(ts, tier, dir, first, {', '.join(RACE_FEEDS)}, dur) "
                   f"VALUES(?,?,?,?,{','.join('?' * len(RACE_FEEDS))},?)",
                   (ts, tier, int(sign), first, *[at_ms.get(f) for f in RACE_FEEDS], dur))


def redeem_get(slug: str) -> dict | None:
    row = conn().execute("SELECT * FROM mk_redeem WHERE slug=?", (slug,)).fetchone()
    return dict(row) if row else None


def redeem_set(slug: str, condition_id: str | None, status: str, note: str = "", ts: float | None = None) -> None:
    conn().execute("INSERT INTO mk_redeem(slug, condition_id, status, tries, ts, note) VALUES(?,?,?,1,?,?) "
                   "ON CONFLICT(slug) DO UPDATE SET condition_id=COALESCE(excluded.condition_id, condition_id), "
                   "status=excluded.status, tries=tries+1, ts=excluded.ts, note=excluded.note",
                   (slug, condition_id, status, ts or time.time(), note[:300]))


# ------------------------------------------------------------------ 🏟 спорт ----

SPORT_KEEP_DAYS = 7


def sp_market(row: dict) -> None:
    cols = ("id", "ts", "game", "league", "question", "mtype", "outcomes", "tok_a", "tok_b", "delay_ms", "sec_delay",
            "tick", "volume", "liquidity", "start")
    conn().execute(f"INSERT OR REPLACE INTO sp_markets({', '.join(cols)}) VALUES({','.join('?' * len(cols))})",
                   tuple(row.get(k) for k in cols))


def sp_snaps(rows: list[tuple]) -> None:
    if not rows:
        return
    c = conn()
    c.execute("BEGIN")
    try:
        c.executemany("INSERT INTO sp_snap(ts, mid, bid_a, ask_a, bid_b, ask_b, bsz_a, asz_a, bsz_b, asz_b, age_ms) "
                      "VALUES(?,?,?,?,?,?,?,?,?,?,?)", rows)
        c.execute("COMMIT")
    except Exception:
        c.execute("ROLLBACK")
        raise


def sp_trades(rows: list[tuple]) -> None:
    if not rows:
        return
    c = conn()
    c.execute("BEGIN")
    try:
        c.executemany("INSERT INTO sp_trades(ts, mid, outcome, price, size, side, server_ms) VALUES(?,?,?,?,?,?,?)",
                      rows)
        c.execute("COMMIT")
    except Exception:
        c.execute("ROLLBACK")
        raise


def sp_ticks(rows: list[tuple]) -> None:
    """🎯 Каждое изменение лучших цен первого исхода вокруг смены счёта: (ts, рынок, bid, ask, объёмы, отметка биржи)."""
    if not rows:
        return
    c = conn()
    c.execute("BEGIN")
    try:
        c.executemany("INSERT INTO sp_ticks(ts, mid, bid, ask, bsz, asz, server_ms) VALUES(?,?,?,?,?,?,?)", rows)
        c.execute("COMMIT")
    except Exception:
        c.execute("ROLLBACK")
        raise


def sp_event(ts: float, game: str, league: str, status: str, live: bool, ended: bool, score: str, period: str,
             elapsed: str) -> None:
    conn().execute("INSERT INTO sp_events(ts, game, league, status, live, ended, score, period, elapsed) "
                   "VALUES(?,?,?,?,?,?,?,?,?)", (ts, game, league, status, int(bool(live)), int(bool(ended)), score,
                                                  period, elapsed))


# ------------------------------------------------------- 🔎 сканер кошельков ----

WX_MARKET_COLS = ("cid", "slug", "coin", "tf", "start", "end", "up_idx", "winner", "status")
WX_WD_COLS = ("wallet", "day", "tf", "coin", "n", "pnl", "pnl2", "cost", "wins", "fee", "fills", "both_", "sold")
WX_STRAT_COLS = ("wallet", "tf", "n", "pnl", "cost", "roi", "winrate", "t", "days", "good_days", "dd", "pnl_h1",
                 "pnl_h2", "avg_cost", "both_share", "sold_share", "coins", "passed", "why", "rank", "ts")
WX_ENTRY_COLS = ("wallet", "cid", "slug", "coin", "tf", "start", "end", "first_ts", "t_left", "side", "price", "cost",
                 "pnl", "win", "maker_share", "both_", "sold", "buys", "dist_pct", "dist_atr", "mom60", "mom300")
WX_TRADE_COLS = ("wallet", "ts", "cid", "slug", "coin", "tf", "t_left", "outcome", "side", "price", "size", "role",
                 "tx", "dist_pct", "dist_atr", "mom60")


def _tx(fn):
    """Всё внутри fn(c) — одной транзакцией (или ничего)."""
    c = conn()
    c.execute("BEGIN")
    try:
        out = fn(c)
        c.execute("COMMIT")
        return out
    except Exception:
        c.execute("ROLLBACK")
        raise


def wx_markets_add(rows: list[dict], now: float | None = None) -> int:
    """Новые рынки (уже известные не трогаем). Возвращает, сколько добавилось."""
    now = time.time() if now is None else now
    if not rows:
        return 0

    def go(c):
        before = c.total_changes
        c.executemany(f"INSERT OR IGNORE INTO wx_markets({', '.join(WX_MARKET_COLS)}, ts) VALUES "
                      f"({', '.join('?' * len(WX_MARKET_COLS))}, ?)",
                      [tuple(r.get(k) for k in WX_MARKET_COLS) + (now,) for r in rows])
        return c.total_changes - before
    return _tx(go)


def wx_market_resolve(cid: str, winner: int | None, up_idx: int | None = None) -> None:
    conn().execute("UPDATE wx_markets SET winner=?, up_idx=COALESCE(?, up_idx), "
                   "status=CASE WHEN status='pending' AND ? IS NOT NULL THEN 'new' ELSE status END WHERE cid=?",
                   (winner, up_idx, winner, cid))


def wx_markets_where(status: str, limit: int, tfs: list[str] | None = None, end_before: float | None = None,
                     oldest_first: bool = False, coin: str | None = None,
                     coins: list[str] | tuple | None = None) -> list[dict]:
    q = "SELECT * FROM wx_markets WHERE status=?"
    args: list = [status]
    if tfs:
        q += f" AND tf IN ({', '.join('?' * len(tfs))})"
        args += list(tfs)
    if coin:
        q += " AND coin=?"
        args.append(coin)
    if coins:
        q += f" AND coin IN ({', '.join('?' * len(coins))})"
        args += list(coins)
    if end_before is not None:
        q += " AND end<?"
        args.append(int(end_before))
    q += f" ORDER BY end {'ASC' if oldest_first else 'DESC'} LIMIT ?"
    args.append(int(limit))
    return [dict(r) for r in conn().execute(q, args).fetchall()]


def wx_market_get(cid: str) -> dict | None:
    r = conn().execute("SELECT * FROM wx_markets WHERE cid=?", (cid,)).fetchone()
    return dict(r) if r else None


def wx_commit_batch(done: list[tuple], wd_rows: list[tuple], names: list[tuple], now: float | None = None) -> None:
    """Разобранные рынки + итоги кошельков + имена — одной транзакцией (иначе при сбое итоги задвоятся).
    done: (cid, строк, кошельков, оборот $, дочитали ли до конца); wd_rows — в порядке WX_WD_COLS."""
    now = time.time() if now is None else now

    def go(c):
        c.executemany(
            f"INSERT INTO wx_wd({', '.join(WX_WD_COLS)}) VALUES ({', '.join('?' * len(WX_WD_COLS))}) "
            "ON CONFLICT(wallet, day, tf, coin) DO UPDATE SET n=n+excluded.n, pnl=pnl+excluded.pnl, "
            "pnl2=pnl2+excluded.pnl2, cost=cost+excluded.cost, wins=wins+excluded.wins, fee=fee+excluded.fee, "
            "fills=fills+excluded.fills, both_=both_+excluded.both_, sold=sold+excluded.sold", wd_rows)
        c.executemany("INSERT INTO wx_names(wallet, name, pseudonym, ts) VALUES (?,?,?,?) ON CONFLICT(wallet) DO "
                      "UPDATE SET name=excluded.name, pseudonym=excluded.pseudonym, ts=excluded.ts",
                      [(w, n, p, now) for w, n, p in names])
        c.executemany("UPDATE wx_markets SET status='done', rows=?, wallets=?, volume=?, complete=?, ts=? "
                      "WHERE cid=?", [(r, w, v, int(bool(full)), now, cid) for cid, r, w, v, full in done])
    _tx(go)


def wx_slice_get(t0: int) -> dict | None:
    r = conn().execute("SELECT * FROM wx_slices WHERE t0=?", (int(t0),)).fetchone()
    return dict(r) if r else None


def wx_slice_set(t0: int, status: str, found: int, now: float | None = None) -> None:
    conn().execute("INSERT INTO wx_slices(t0, status, found, ts) VALUES (?,?,?,?) ON CONFLICT(t0) DO UPDATE SET "
                   "status=excluded.status, found=excluded.found, ts=excluded.ts",
                   (int(t0), status, int(found), time.time() if now is None else now))


def wx_strat_replace(rows: list[dict]) -> None:
    def go(c):
        c.execute("DELETE FROM wx_strat")
        c.executemany(f"INSERT INTO wx_strat({', '.join(WX_STRAT_COLS)}) VALUES ({', '.join('?' * len(WX_STRAT_COLS))})",
                      [tuple(r.get(k) for k in WX_STRAT_COLS) for r in rows])
    _tx(go)


def wx_strat_list(tf: str | None = None, passed_only: bool = True, order: str = "t", limit: int = 10,
                  offset: int = 0) -> list[dict]:
    q = "SELECT * FROM wx_strat WHERE 1=1"
    args: list = []
    if tf:
        q += " AND tf=?"
        args.append(tf)
    if passed_only:
        q += " AND passed=1"
    q += " ORDER BY " + ("pnl DESC" if order == "pnl" else "t DESC, pnl DESC") + " LIMIT ? OFFSET ?"
    args += [int(limit), int(offset)]
    return [dict(r) for r in conn().execute(q, args).fetchall()]


def wx_strat_count(tf: str | None = None, passed_only: bool = True) -> int:
    q = "SELECT COUNT(*) FROM wx_strat WHERE 1=1"
    args: list = []
    if tf:
        q += " AND tf=?"
        args.append(tf)
    if passed_only:
        q += " AND passed=1"
    return int(conn().execute(q, args).fetchone()[0])


def wx_strat_for(wallet: str) -> list[dict]:
    return [dict(r) for r in conn().execute("SELECT * FROM wx_strat WHERE wallet=? ORDER BY n DESC",
                                            (wallet,)).fetchall()]


def wx_name(wallet: str) -> str:
    r = conn().execute("SELECT name, pseudonym FROM wx_names WHERE wallet=?", (wallet,)).fetchone()
    if not r:
        return ""
    return (r["name"] or r["pseudonym"] or "").strip()


def wx_prof_set(wallet: str, data: dict, entries: list[dict], now: float | None = None) -> None:
    now = time.time() if now is None else now

    def go(c):
        c.execute("INSERT INTO wx_prof(wallet, ts, data) VALUES (?,?,?) ON CONFLICT(wallet) DO UPDATE SET "
                  "ts=excluded.ts, data=excluded.data", (wallet, now, json.dumps(data, ensure_ascii=False)))
        c.execute("DELETE FROM wx_entries WHERE wallet=?", (wallet,))
        c.executemany(f"INSERT OR REPLACE INTO wx_entries({', '.join(WX_ENTRY_COLS)}) VALUES "
                      f"({', '.join('?' * len(WX_ENTRY_COLS))})",
                      [tuple(e.get(k) for k in WX_ENTRY_COLS) for e in entries])
    _tx(go)


def wx_prof_get(wallet: str) -> dict | None:
    r = conn().execute("SELECT ts, data FROM wx_prof WHERE wallet=?", (wallet,)).fetchone()
    if not r:
        return None
    try:
        d = json.loads(r["data"])
    except ValueError:
        return None
    d["_ts"] = r["ts"]
    return d


def wx_watch_list() -> list[dict]:
    return [dict(r) for r in conn().execute("SELECT * FROM wx_watch ORDER BY added").fetchall()]


def wx_watch_add(wallet: str, now: float | None = None) -> None:
    conn().execute("INSERT OR IGNORE INTO wx_watch(wallet, added, notify, last_ts) VALUES (?,?,0,0)",
                   (wallet, time.time() if now is None else now))


def wx_watch_remove(wallet: str) -> None:
    conn().execute("DELETE FROM wx_watch WHERE wallet=?", (wallet,))


def wx_watch_update(wallet: str, **fields) -> None:
    if fields:
        sets = ", ".join(f"{k}=?" for k in fields)
        conn().execute(f"UPDATE wx_watch SET {sets} WHERE wallet=?", tuple(fields.values()) + (wallet,))


def wx_trades_add(rows: list[dict]) -> int:
    if not rows:
        return 0

    def go(c):
        before = c.total_changes
        c.executemany(f"INSERT OR IGNORE INTO wx_trades({', '.join(WX_TRADE_COLS)}) VALUES "
                      f"({', '.join('?' * len(WX_TRADE_COLS))})", [tuple(r.get(k) for k in WX_TRADE_COLS) for r in rows])
        return c.total_changes - before
    return _tx(go)


def wx_trades_for(wallet: str, limit: int = 10) -> list[dict]:
    return [dict(r) for r in conn().execute("SELECT * FROM wx_trades WHERE wallet=? ORDER BY ts DESC LIMIT ?",
                                            (wallet, int(limit))).fetchall()]


def wx_seen_cids(wallet: str, cids: list[str]) -> set:
    """В каких из этих рынков у кошелька уже есть записанные сделки (⭐: новый ли это вход)."""
    out: set = set()
    cids = list(cids)
    for i in range(0, len(cids), 500):
        part = cids[i:i + 500]
        out |= {r[0] for r in conn().execute(
            f"SELECT DISTINCT cid FROM wx_trades WHERE wallet=? AND cid IN ({', '.join('?' * len(part))})",
            [wallet] + part).fetchall()}
    return out


def wx_counts() -> dict:
    c = conn()
    out = {"by": {}}
    for r in c.execute("SELECT tf, status, COUNT(*) n, MIN(end) e0 FROM wx_markets GROUP BY tf, status").fetchall():
        out["by"].setdefault(r["tf"], {})[r["status"]] = (int(r["n"]), r["e0"])
    out["wallets"] = int(c.execute("SELECT COUNT(*) FROM wx_names").fetchone()[0])
    r = c.execute("SELECT MIN(end) FROM wx_markets WHERE status='done'").fetchone()
    out["oldest_done"] = r[0] if r else None
    return out


def wx_prune(keep_days: int, now: float | None = None) -> None:
    now = time.time() if now is None else now
    edge = int(now - keep_days * 86400)
    c = conn()
    c.execute("DELETE FROM wx_wd WHERE day<?", (edge // 86400,))
    c.execute("DELETE FROM wx_markets WHERE end<?", (edge,))
    c.execute("DELETE FROM wx_slices WHERE t0<?", (edge,))
    c.execute("DELETE FROM wx_trades WHERE ts<?", (edge,))
    c.execute("DELETE FROM wx_entries WHERE end<?", (edge,))


def table_rows(table: str, since_ts: float = 0.0) -> tuple[list[str], list[tuple]]:
    """Для выгрузки: колонки и строки таблицы (по времени ts / start_ts не раньше since_ts)."""
    if table not in ("mk_windows", "mk_fills", "mk_orders", "mk_guard", "mk_live", "mk_redeem", "mk_race"):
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
    c.execute("DELETE FROM mk_race WHERE ts<?", (edge,))
    sp_edge = now - min(keep_days, SPORT_KEEP_DAYS) * 86400        # 🏟 снимков много — держим меньше
    for t in ("sp_snap", "sp_trades", "sp_events", "sp_ticks"):
        c.execute(f"DELETE FROM {t} WHERE ts<?", (sp_edge,))
    c.execute("UPDATE mk_windows SET path=NULL WHERE start_ts<? AND path IS NOT NULL", (int(edge),))
