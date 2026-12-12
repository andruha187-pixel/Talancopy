"""
Загрузка истории: закрытые киберспортивные события за N дней → рынки «матч» и «карта» → все сделки каждого рынка.

Порядок — от свежих к старым, так что отчёт можно смотреть, не дожидаясь конца. Раз в REFRESH_HOURS
дозагружаются матчи за последние 3 дня. Прерванная загрузка продолжается с того же места (статус рынка в базе).
"""
from __future__ import annotations
import asyncio
import logging
import time

from config import settings
from src import classify, dataapi, gamma, runtime_state, storage
from src.net import ApiError

log = logging.getLogger("esports.backfill")

STATE: dict = {"running": False, "phase": "", "days": 0, "events": 0, "markets": 0, "queued": 0, "done": 0,
               "ok": 0, "empty": 0, "err": 0, "started": 0.0, "finished": 0.0, "last_error": "", "stop": False,
               "sources": {}}
_req: asyncio.Event | None = None
_req_days: list = []
notify = None          # ставит main: async notify(text)


def _event() -> asyncio.Event:
    global _req
    if _req is None:
        _req = asyncio.Event()
    return _req


def request(days: int) -> None:
    _req_days.append(int(days))
    _event().set()


def stop() -> None:
    STATE["stop"] = True


async def on_event(ev: dict, source: str) -> None:
    er = classify.event_row(ev, source)
    storage.upsert_event(er)
    STATE["events"] += 1
    kinds = runtime_state.kinds()
    for m in ev.get("markets") or []:
        if not isinstance(m, dict):
            continue
        mr = classify.market_row(ev, m, er["game"])
        if mr is None:
            continue
        st = storage.upsert_market(mr, kinds)
        STATE["markets"] += 1
        if st == "new":
            STATE["queued"] += 1


async def fetch_one(row) -> str:
    cid = row["cid"]
    try:
        trades, trunc = await dataapi.fetch_trades(cid)
        t, p, u, f = dataapi.trades_to_path(trades, cid)
        src = "trades"
        if len(t) < 3 and row["tok0"] and row["start_ts"]:
            end = row["closed_ts"] or (row["start_ts"] + 12 * 3600)
            tt, pp = await dataapi.fetch_price_history(row["tok0"], row["start_ts"] - 6 * 3600, end)
            if len(tt) >= 3:
                t, p, u, f, src = tt, pp, [0.0] * len(tt), [0] * len(tt), "prices"
        if not t:
            storage.set_market_status(cid, "empty", 0)
            return "empty"
        storage.save_path(cid, t, p, u, f, truncated=trunc, src=src)
        storage.set_market_status(cid, "ok", len(t))
        return "ok"
    except ApiError as exc:
        STATE["last_error"] = str(exc)[:200]
        storage.set_market_status(cid, "err", err=str(exc))
        return "err"


async def run_backfill(days: int, quiet: bool = False) -> dict:
    STATE.update(running=True, phase="поиск матчей", days=days, events=0, markets=0, queued=0, done=0, ok=0,
                 empty=0, err=0, started=time.time(), finished=0.0, stop=False)
    try:
        STATE["sources"] = await gamma.discover(days, closed=True, on_event=on_event, stop=lambda: STATE["stop"])
        storage.retry_errors()
        STATE["phase"] = "сделки по рынкам"
        kinds = runtime_state.kinds()
        while not STATE["stop"]:
            rows = storage.markets_todo(kinds, 100)
            if not rows:
                break
            for row in rows:
                if STATE["stop"]:
                    break
                res = await fetch_one(row)
                STATE["done"] += 1
                STATE[res] = STATE.get(res, 0) + 1
        STATE["phase"] = "остановлено" if STATE["stop"] else "готово"
    except Exception as exc:  # noqa: BLE001 — не роняем бота
        log.exception("Загрузка истории упала")
        STATE["phase"] = "ошибка"
        STATE["last_error"] = f"{type(exc).__name__}: {exc}"[:300]
    finally:
        STATE["running"] = False
        STATE["finished"] = time.time()
        storage.kv_set("backfill_last", {k: STATE[k] for k in ("days", "events", "markets", "done", "ok", "empty",
                                                               "err", "started", "finished", "phase")})
    if not quiet and notify is not None:
        try:
            await notify(done_text())
        except Exception:  # noqa: BLE001
            pass
    return dict(STATE)


def done_text() -> str:
    c = storage.counts()
    mins = max(1, int((STATE["finished"] - STATE["started"]) / 60)) if STATE["finished"] else 0
    return (f"📥 История за {STATE['days']} дн.: {STATE['phase']} за {mins} мин.\n"
            f"Событий: {STATE['events']}, рынков: {STATE['markets']} (в очереди было {STATE['queued']}).\n"
            f"Сделки загружены: {STATE['ok']}, пусто: {STATE['empty']}, ошибок: {STATE['err']}.\n"
            f"В базе готово к анализу: матчей {c.get('ok_match', 0)}, карт {c.get('ok_map', 0)}.\n"
            "Жми «📈 Отчёт».")


DISCOVER_V = 2      # v2: курсорная выдача /events/keyset — старый поиск упирался в предел offset и мог пропустить матчи


def needs_full_pass() -> bool:
    return settings.AUTO_BACKFILL and (not storage.kv_get("backfill_first_done")
                                       or int(storage.kv_get("discover_v") or 1) < DISCOVER_V)


async def run_forever() -> None:
    ev = _event()
    if needs_full_pass():
        request(settings.BACKFILL_DAYS)
    while True:
        try:
            await asyncio.wait_for(ev.wait(), timeout=settings.REFRESH_HOURS * 3600)
            ev.clear()
            days = max(_req_days) if _req_days else settings.BACKFILL_DAYS
            _req_days.clear()
            await run_backfill(days)
            storage.kv_set("backfill_first_done", True)
            if days >= settings.BACKFILL_DAYS:
                storage.kv_set("discover_v", DISCOVER_V)
        except asyncio.TimeoutError:
            await run_backfill(3, quiet=True)          # дозагрузка свежих матчей
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001
            log.exception("Цикл истории")
            await asyncio.sleep(60)
