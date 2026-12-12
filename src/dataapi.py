"""
Data API v2: все сделки рынка (лента по condition, курсор до конца) → ценовой путь исхода 0.

Сделка по исходу 1 по цене q — это цена исхода 0 = 1 − q. Знак тейкера: +1 — тейкер купил исход 0 (или продал
исход 1), −1 — наоборот. Запасной путь — /v2/prices-history (сетка 1–5 мин, хуже, но лучше, чем ничего).
"""
from __future__ import annotations
import logging

from config import settings
from src.net import ApiError, api
from src.util import fnum, now

log = logging.getLogger("esports.data")


def _url(path: str) -> str:
    return settings.DATA_URL.rstrip("/") + path


def _page(resp) -> tuple[list, str | None]:
    if isinstance(resp, list):
        return resp, None
    if isinstance(resp, dict):
        data = resp.get("data") or []
        pag = resp.get("pagination") or {}
        cur = pag.get("next_cursor") if isinstance(pag, dict) else None
        if not cur and isinstance(pag, dict) and pag.get("has_more") and resp.get("next_cursor"):
            cur = resp.get("next_cursor")
        return (data if isinstance(data, list) else []), (cur or None)
    return [], None


async def fetch_trades(cid: str, max_pages: int | None = None, min_usd: float | None = None) -> tuple[list, bool]:
    """Сырые сделки рынка (все страницы). Возвращает (сделки, обрезано_ли)."""
    max_pages = max_pages or settings.MAX_TRADE_PAGES
    min_usd = settings.TRADES_MIN_USD if min_usd is None else min_usd
    params = {"condition": cid, "limit": 1000, "taker_only": "true"}
    if min_usd and min_usd > 0:
        params["filter_type"] = "CASH"
        params["filter_amount"] = min_usd
    out: list = []
    cursor = None
    for _ in range(max_pages):
        p = dict(params)
        if cursor:
            p["cursor"] = cursor
        data, cursor = _page(await api.get(_url("/v2/trades"), p))
        out.extend(x for x in data if isinstance(x, dict))
        if not cursor:
            return out, False
    return out, True


def trades_to_path(trades: list, cid: str | None = None) -> tuple[list, list, list, list]:
    """Сделки → (t, p0, usd, знак) по времени. Сделки другого рынка (если API вернул лишнее) — отбрасываем."""
    rows = []
    for i, tr in enumerate(trades):
        if cid and tr.get("condition_id") and str(tr.get("condition_id")) != cid:
            continue
        ts = fnum(tr.get("timestamp"))
        price = fnum(tr.get("price"))
        size = fnum(tr.get("size")) or 0.0
        oi = tr.get("outcome_index")
        if ts is None or price is None or oi is None or not (0.0 <= price <= 1.0):
            continue
        try:
            oi = int(oi)
        except (TypeError, ValueError):
            continue
        if ts > 1e11:
            ts /= 1000.0
        side = str(tr.get("side") or "").upper()
        p0 = price if oi == 0 else 1.0 - price
        buy0 = (oi == 0 and side == "BUY") or (oi == 1 and side == "SELL")
        sign = 1 if buy0 else (-1 if side in ("BUY", "SELL") else 0)
        rows.append((int(ts), i, p0, size * price, sign))
    # лента может идти от новых к старым: сортируем по времени; внутри секунды — в обратном порядке ленты,
    # если лента шла от новых к старым (первая сделка новее последней)
    newest_first = len(rows) > 1 and rows[0][0] > rows[-1][0]
    rows.sort(key=lambda r: (r[0], -r[1] if newest_first else r[1]))
    return [r[0] for r in rows], [r[2] for r in rows], [r[3] for r in rows], [r[4] for r in rows]


async def fetch_price_history(token: str, start: int, end: int) -> tuple[list, list]:
    """Запасной путь: /v2/prices-history с шагом 60 с (свежие) или 300 с. Возвращает (t, p) по токену."""
    if end <= start:                      # рынок закрыт раньше «начала» (перенос/отмена) — берём 2 дня до закрытия
        start = end - 2 * 86400
    age_days = (now() - end) / 86400
    t_out, p_out = [], []
    for bucket in ((60, 300) if age_days < 6 else (300, 1800)):
        t_out, p_out = [], []
        s = max(start, end - 15 * 86400 + 60)
        params = {"token_id": token, "start": int(s), "end": int(end) + 1, "bucket_seconds": bucket}
        cursor = None
        try:
            for _ in range(20):
                p = dict(params)
                if cursor:
                    p["cursor"] = cursor
                data, cursor = _page(await api.get(_url("/v2/prices-history"), p))
                for pt in data:
                    ts, pr = fnum(pt.get("timestamp")), fnum(pt.get("price"))
                    if ts is not None and pr is not None and int(pt.get("resolution_seconds") or 1) != 0:
                        t_out.append(int(ts))
                        p_out.append(pr)
                if not cursor:
                    break
        except ApiError as exc:
            log.info("prices-history %s: %s", token[:10], exc)
            continue
        if t_out:
            break
    return t_out, p_out
