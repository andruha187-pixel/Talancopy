"""
CLOB: стаканы пачкой (POST /books). Лучшие цены считаем сами (max bid / min ask) — порядок в ответе не важен.

Если в пачке есть токен без стакана (матч закончился, торги закрыты), сервер может отвергнуть весь запрос —
тогда пачку разбираем поштучно (GET /book), а «мёртвые» токены помечаем {"dead": True}, чтобы один закончившийся
рынок не оставлял без стакана все остальные.
"""
from __future__ import annotations

from config import settings
from src.net import ApiError, api
from src.util import fnum


def _url(path: str) -> str:
    return settings.CLOB_URL.rstrip("/") + path


def best(levels, kind: str) -> tuple[float | None, float]:
    """(лучшая цена, объём на ней) из списка [{price,size}] — kind 'bid' (максимум) или 'ask' (минимум)."""
    bestp, bests = None, 0.0
    for lv in levels or []:
        if isinstance(lv, dict):
            p, s = fnum(lv.get("price")), fnum(lv.get("size")) or 0.0
        elif isinstance(lv, (list, tuple)) and len(lv) >= 2:
            p, s = fnum(lv[0]), fnum(lv[1]) or 0.0
        else:
            continue
        if p is None or s <= 0:
            continue
        if bestp is None or (p > bestp if kind == "bid" else p < bestp):
            bestp, bests = p, s
        elif p == bestp:
            bests += s
    return bestp, bests


def parse_book(b: dict) -> dict:
    bid, bsz = best(b.get("bids"), "bid")
    ask, asz = best(b.get("asks"), "ask")
    return {"bid": bid, "bid_sz": bsz, "ask": ask, "ask_sz": asz, "last": fnum(b.get("last_trade_price")),
            "raw_ts": b.get("timestamp")}


def is_empty(bk: dict | None) -> bool:
    """Стакана нет: токен «мёртвый» или в стакане ни одной заявки."""
    return not bk or bool(bk.get("dead")) or (bk.get("bid") is None and bk.get("ask") is None)


async def book_one(token: str) -> dict:
    try:
        b = await api.get(_url("/book"), {"token_id": token}, tries=3)
    except ApiError as exc:
        if 400 <= exc.status < 500 and exc.status != 429:
            return {"dead": True}
        raise
    return parse_book(b) if isinstance(b, dict) else {"dead": True}


async def books(tokens: list[str]) -> dict:
    """{token: {"bid","bid_sz","ask","ask_sz","last","raw_ts"} или {"dead": True}} по пачке токенов (по 20)."""
    out: dict = {}
    toks = [t for t in tokens if t]
    for i in range(0, len(toks), 20):
        chunk = toks[i:i + 20]
        try:
            data = await api.post(_url("/books"), [{"token_id": t} for t in chunk])
        except ApiError as exc:
            if exc.status == 429 or exc.status >= 500 or exc.status == 0:
                raise
            for t in chunk:                       # пачку отвергли (4xx) — поштучно
                out[t] = await book_one(t)
            continue
        if isinstance(data, dict):
            data = data.get("data") or []
        for b in data or []:
            if isinstance(b, dict):
                tok = str(b.get("asset_id") or b.get("token_id") or "")
                if tok:
                    out[tok] = parse_book(b)
        for t in chunk:
            if t not in out:                      # сервер молча пропустил токен — стакана нет
                out[t] = {"dead": True}
    return out
