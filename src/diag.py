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


async def build() -> tuple[str, str]:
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
        url = settings.GAMMA_URL.rstrip("/") + "/events"
        base = {"tag_slug": settings.ESPORTS_TAG_SLUG, "closed": closed, "limit": 5}
        if closed == "true":                    # свежие закрытые (фильтр даты может не приниматься — тогда без него)
            try:
                return await api.get(url, dict(base, end_date_min=iso(time.time() - 5 * 86400)))
            except Exception:  # noqa: BLE001
                pass
        return await api.get(url, base)
    await _try(out, "events_closed_raw", events("true"))
    await _try(out, "events_open_raw", events("false"))
    for key in ("events_closed_raw", "events_open_raw"):
        v = out[key]
        if isinstance(v, list):
            out[key] = [_trim_event(e) for e in v[:3] if isinstance(e, dict)]
            kinds: dict = {}
            keys: set = set()
            for e in v:
                for m in (e.get("markets") or []) if isinstance(e, dict) else []:
                    if isinstance(m, dict):
                        kinds[classify.classify_market(m)[0]] = kinds.get(classify.classify_market(m)[0], 0) + 1
                        keys |= set(m.keys())
            out[key + "_kinds"] = kinds
            out[key + "_market_keys"] = sorted(keys)
            lines.append(f"{key}: событий {len(v)}, типы рынков {kinds}")
        else:
            lines.append(f"{key}: {str(v)[:200]}")

    # сделки и история цены одного закрытого рынка «матч»
    cid = tok = None
    for e in out.get("events_closed_raw") or []:
        for m in e.get("markets") or []:
            if classify.classify_market(m)[0] in ("match", "map") and m.get("conditionId"):
                cid = m.get("conditionId")
                toks = parse_list(m.get("clobTokenIds")) or parse_list(m.get("positionIds"))
                tok = str(toks[0]) if toks else None
                break
        if cid:
            break
    if cid:
        async def trades():
            raw = await api.get(settings.DATA_URL.rstrip("/") + "/v2/trades",
                                {"condition": cid, "limit": 5, "taker_only": "true"})
            return raw
        await _try(out, "trades_raw", trades())

        async def path():
            tr, trunc = await dataapi.fetch_trades(cid, max_pages=5)
            t, p, u, f = dataapi.trades_to_path(tr, cid)
            return {"n_trades": len(tr), "truncated": trunc, "first": list(zip(t[:5], p[:5])),
                    "last": list(zip(t[-5:], p[-5:]))}
        await _try(out, "trades_path", path())
        lines.append(f"сделки {cid[:12]}…: {str(out.get('trades_path'))[:200]}")
        if tok:
            async def ph():
                return await api.get(settings.DATA_URL.rstrip("/") + "/v2/prices-history",
                                     {"token_id": tok, "interval": "1w", "bucket_seconds": 300, "limit": 5})
            await _try(out, "prices_history_raw", ph())
    else:
        lines.append("закрытых рынков «матч/карта» в образце нет")

    # стакан одного открытого рынка
    otoks = []
    for e in out.get("events_open_raw") or []:
        for m in e.get("markets") or []:
            if classify.classify_market(m)[0] in ("match", "map"):
                otoks = [str(x) for x in (parse_list(m.get("clobTokenIds")) or parse_list(m.get("positionIds")))]
                if otoks:
                    break
        if otoks:
            break
    if otoks:
        async def bk_raw():
            raw = await api.post(settings.CLOB_URL.rstrip("/") + "/books", [{"token_id": t} for t in otoks[:2]])
            if isinstance(raw, list):
                for b in raw:
                    if isinstance(b, dict):
                        b["bids"] = (b.get("bids") or [])[:5]
                        b["asks"] = (b.get("asks") or [])[:5]
            return raw
        await _try(out, "books_raw", bk_raw())
        await _try(out, "books_parsed", clob.books(otoks[:2]))
        lines.append(f"стакан: {str(out.get('books_parsed'))[:200]}")

    # пара сообщений Sports WebSocket
    async def ws_sample():
        import websockets
        msgs = []
        async with websockets.connect(settings.SPORTS_WS_URL, ping_interval=None, close_timeout=3) as ws:
            end = time.time() + 8
            while time.time() < end and len(msgs) < 6:
                try:
                    raw = await asyncio.wait_for(ws.recv(), timeout=max(0.1, end - time.time()))
                except asyncio.TimeoutError:
                    break
                txt = raw.decode() if isinstance(raw, (bytes, bytearray)) else str(raw)
                if txt.strip().lower() == "ping":
                    await ws.send("pong")
                    continue
                msgs.append(txt[:600])
        return msgs
    await _try(out, "sports_ws_sample", asyncio.wait_for(ws_sample(), timeout=20))
    lines.append(f"Sports WS: {len(out['sports_ws_sample']) if isinstance(out['sports_ws_sample'], list) else out['sports_ws_sample']} сообщ.")

    out["db_counts"] = storage.counts()
    out["api"] = {"calls": api.calls, "errors": api.errors, "last_error": api.last_error}
    os.makedirs(settings.EXPORT_DIR, exist_ok=True)
    path = os.path.join(settings.EXPORT_DIR, f"diag_esports_{time.strftime('%Y%m%d_%H%M', time.gmtime())}.json")
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(out, fh, ensure_ascii=False, indent=1, default=str)
    return "\n".join(lines), path
