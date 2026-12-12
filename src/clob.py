"""CLOB: стаканы пачкой (POST /books). Лучшие цены считаем сами (max bid / min ask) — порядок в ответе не важен."""
from __future__ import annotations

from config import settings
from src.net import api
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


async def books(tokens: list[str]) -> dict:
    """{token: {"bid","bid_sz","ask","ask_sz","last","raw_ts"}} по пачке токенов (по 20 за запрос)."""
    out: dict = {}
    toks = [t for t in tokens if t]
    for i in range(0, len(toks), 20):
        chunk = toks[i:i + 20]
        data = await api.post(_url("/books"), [{"token_id": t} for t in chunk])
        if isinstance(data, dict):
            data = data.get("data") or []
        for b in data or []:
            if not isinstance(b, dict):
                continue
            tok = str(b.get("asset_id") or b.get("token_id") or "")
            bid, bsz = best(b.get("bids"), "bid")
            ask, asz = best(b.get("asks"), "ask")
            out[tok] = {"bid": bid, "bid_sz": bsz, "ask": ask, "ask_sz": asz,
                        "last": fnum(b.get("last_trade_price")), "raw_ts": b.get("timestamp")}
    return out
