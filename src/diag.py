"""
Диагностика: живые образцы ответов всех API в один JSON — чтобы проверить форматы полей (бот писался без доступа
к API из среды разработки). Пришли этот файл — по нему видно, что парсится не так.
"""
from __future__ import annotations
import asyncio
import json
import os
import time

from config import settings
from src import classify, clob, dataapi, gamma, storage
from src.net import api
from src.util import iso, parse_list


def _trim_market(m: dict) -> dict:
    out = {}
    for k, v in m.items():
        if isinstance(v, str) and len(v) > 300:
            v = v[:300] + "…"
        out[k] = v
    return out


def _trim_event(ev: dict, max_markets: int = 8) -> dict:
    out = {k: v for k, v in ev.items() if k != "markets"}
    for k, v in list(out.items()):
        if isinstance(v, str) and len(v) > 300:
            out[k] = v[:300] + "…"
        if isinstance(v, list) and len(v) > 10:
            out[k] = v[:10]
    out["markets"] = [_trim_market(m) for m in (ev.get("markets") or [])[:max_markets] if isinstance(m, dict)]
    out["_n_markets"] = len(ev.get("markets") or [])
    return out


async def _try(out: dict, key: str, coro):
    try:
        out[key] = await coro
    except Exception as exc:  # noqa: BLE001
        out[key] = {"error": f"{type(exc).__name__}: {exc}"[:500]}


async def build(ws_seconds: float = 12.0) -> tuple[str, str]:
    out: dict = {"ts": time.time(), "settings": {"tag_slug": settings.ESPORTS_TAG_SLUG,
                                                 "codes": settings.ESPORTS_CODES}}
    lines = ["🩺 Диагностика API"]

    async def sports():
        data = await gamma.get_sports()
        es = [s for s in data if isinstance(s, dict) and (str(s.get("sport") or "").lower() in settings.ESPORTS_CODES)]
        return {"n": len(data), "codes": [s.get("sport") for s in data if isinstance(s, dict)], "esports": es,
                "tags_chosen": gamma.esports_tags(data, settings.ESPORTS_CODES)}
    await _try(out, "sports", sports())
    sp = out["sports"]
    lines.append(f"/sports: {sp.get('n', 'ошибка')} видов, киберспорт: "
                 f"{', '.join(str(s.get('sport')) for s in sp.get('esports', []))[:200] or '—'}; "
                 f"теги {list(sp.get('tags_chosen', {}).keys())[:12]}" if "error" not in sp else
                 f"/sports: {sp['error'][:200]}")

    async def events(closed: str):
        """Реальные матчи: курсорная выдача с окном по времени начала (закрытые — за 2 дня, открытые — ±6 ч)."""
        t = time.time()
        params = {"tag_slug": settings.ESPORTS_TAG_SLUG, "closed": closed, "limit": 20}
        if closed == "true":
            params.update(start_time_min=iso(t - 2 * 86400), start_time_max=iso(t - 3 * 3600))
        else:
            params.update(start_time_min=iso(t - 6 * 3600), start_time_max=iso(t + 6 * 3600))
        data = await api.get(settings.GAMMA_URL.rstrip("/") + "/events/keyset", params)
        evs = data.get("events") if isinstance(data, dict) else data
        return {"n": len(evs or []), "has_next_cursor": bool(isinstance(data, dict) and data.get("next_cursor")),
                "events": evs or []}

    raw_events: dict = {}
    for closed, key in (("true", "events_closed"), ("false", "events_open")):
        await _try(out, key, events(closed))
        v = out[key]
        if "error" in v:
            lines.append(f"{key}: {str(v['error'])[:200]}")
            continue
        evs = [e for e in v["events"] if isinstance(e, dict)]
        raw_events[key] = evs
        kinds: dict = {}
        keys: set = set()
        titles = []
        for e in evs:
            ks = {}
            for m in e.get("markets") or []:
                if isinstance(m, dict):
                    k = classify.classify_market(m)[0]
                    kinds[k] = kinds.get(k, 0) + 1
                    ks[k] = ks.get(k, 0) + 1
                    keys |= set(m.keys())
            titles.append({"title": e.get("title"), "slug": e.get("slug"), "startTime": e.get("startTime"),
                           "game": classify.detect_game(e.get("slug"), e.get("title"), e.get("tags")), "kinds": ks})
        # одно событие-матч целиком (рынки: вопрос, группа, тип, исходы, цены, время, задержка, комиссия)
        full = next((e for e in evs if any(classify.classify_market(m)[0] in ("match", "map")
                                           for m in e.get("markets") or [] if isinstance(m, dict))), None)
        out[key] = {"n": v["n"], "has_next_cursor": v["has_next_cursor"], "titles": titles[:20], "kinds": kinds,
                    "market_keys": sorted(keys), "match_event": _trim_event(full, 40) if full else None}
        lines.append(f"{key}: событий {v['n']}, типы рынков {kinds}")

    # сделки и история цены одного закрытого рынка «матч»
    cid = tok = None
    for e in raw_events.get("events_closed") or []:
        for m in e.get("markets") or []:
            if classify.classify_market(m)[0] == "match" and m.get("conditionId"):
                cid = m.get("conditionId")
                toks = parse_list(m.get("clobTokenIds")) or parse_list(m.get("positionIds"))
                tok = str(toks[0]) if toks else None
                break
        if cid:
            break
    if cid:
        async def trades():
            return await api.get(settings.DATA_URL.rstrip("/") + "/v2/trades",
                                 {"condition": cid, "limit": 5, "taker_only": "true"})
        await _try(out, "trades_raw", trades())

        async def path():
            tr, trunc = await dataapi.fetch_trades(cid, max_pages=5)
            t, p, u, f = dataapi.trades_to_path(tr, cid)
            return {"cid": cid, "n_trades": len(tr), "truncated": trunc, "first": list(zip(t[:5], p[:5])),
                    "last": list(zip(t[-5:], p[-5:]))}
        await _try(out, "trades_path", path())
        lines.append(f"сделки матча: {str(out.get('trades_path'))[:200]}")
        if tok:
            async def ph():
                return await api.get(settings.DATA_URL.rstrip("/") + "/v2/prices-history",
                                     {"token_id": tok, "interval": "1w", "bucket_seconds": 300, "limit": 5})
            await _try(out, "prices_history_raw", ph())
    else:
        lines.append("закрытых рынков «матч» за 2 дня в выдаче нет")

    # стакан одного открытого рынка «матч/карта»
    otoks = []
    for e in raw_events.get("events_open") or []:
        for m in e.get("markets") or []:
            if isinstance(m, dict) and classify.classify_market(m)[0] in ("match", "map"):
                otoks = [str(x) for x in (parse_list(m.get("clobTokenIds")) or parse_list(m.get("positionIds")))]
                if otoks:
                    break
        if otoks:
            break
    if otoks:
        async def bk_raw():
            raw = await api.post(settings.CLOB_URL.rstrip("/") + "/books", [{"token_id": t} for t in otoks[:2]])
            if isinstance(raw, list):                  # 5 лучших уровней: заявки на покупку — дороже, на продажу — дешевле
                def px(lv):
                    try:
                        return float(lv.get("price"))
                    except (TypeError, ValueError, AttributeError):
                        return 0.0
                for b in raw:
                    if isinstance(b, dict):
                        b["bids"] = sorted(b.get("bids") or [], key=px, reverse=True)[:5]
                        b["asks"] = sorted(b.get("asks") or [], key=px)[:5]
            return raw
        await _try(out, "books_raw", bk_raw())
        await _try(out, "books_parsed", clob.books(otoks[:2]))
        lines.append(f"стакан: {str(out.get('books_parsed'))[:200]}")

    # пара сообщений Sports WebSocket
    async def ws_sample():
        import websockets
        msgs = []
        async with websockets.connect(settings.SPORTS_WS_URL, ping_interval=None, close_timeout=3) as ws:
            end = time.time() + ws_seconds
            while time.time() < end and len(msgs) < 6:
                try:
                    raw = await asyncio.wait_for(ws.recv(), timeout=max(0.1, end - time.time()))
                except asyncio.TimeoutError:
                    break
                txt = raw.decode() if isinstance(raw, (bytes, bytearray)) else str(raw)
                if txt.strip().lower() == "ping":
                    await ws.send("pong")
                    continue
                low = txt.lower()
                if any(f'"leagueabbreviation":"{c}"' in low or f'"slug":"{c}-' in low for c in settings.ESPORTS_CODES):
                    msgs.append(txt[:600])
        return msgs
    if ws_seconds > 0:
        await _try(out, "sports_ws_sample", asyncio.wait_for(ws_sample(), timeout=ws_seconds + 8))
    else:
        out["sports_ws_sample"] = []
    lines.append(f"Sports WS: {len(out['sports_ws_sample']) if isinstance(out['sports_ws_sample'], list) else out['sports_ws_sample']} сообщ.")

    out["paging"] = gamma.LAST.get("paging")
    out["gamma_sources"] = gamma.LAST.get("sources")
    out["db_counts"] = storage.counts()
    out["api"] = {"calls": api.calls, "errors": api.errors, "last_error": api.last_error}
    os.makedirs(settings.EXPORT_DIR, exist_ok=True)
    path = os.path.join(settings.EXPORT_DIR, f"diag_esports_{time.strftime('%Y%m%d_%H%M', time.gmtime())}.json")
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(out, fh, ensure_ascii=False, indent=1, default=str)
    return "\n".join(lines), path
