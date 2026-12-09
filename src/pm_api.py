"""
Открытые API Polymarket для 🔎 сканера кошельков (ключ не нужен):
  Gamma    — рынки: какие закрылись за час, чем кончились (какой исход выиграл);
  Data API — сделки (v2, /v2/trades): по рынкам (до 20 за запрос) или по кошельку, страницы по курсору.
На каждый сервис — свой ограничитель частоты (SCAN_RPS / GAMMA_RPS). На 429 и 5xx — ждём (Retry-After или
с удвоением) и повторяем; после 429 сами замедляемся. Счётчики — для экрана 📡 Сканер.
"""
from __future__ import annotations
import asyncio
import json
import logging
import time
from datetime import datetime, timezone

import httpx

from config import settings

log = logging.getLogger("pm_api")

stats = {"calls": 0, "errors": 0, "r429": 0, "last_error": "", "last_error_ts": 0.0, "last_ok": 0.0,
         "slow": 1.0}


class ApiError(Exception):
    def __init__(self, status: int, body=None):
        super().__init__(f"HTTP {status}")
        self.status, self.body = status, body


class _Limiter:
    """Не чаще rps() запросов в секунду (общий для всех задач этого сервиса)."""

    def __init__(self, rps):
        self.rps = rps
        self._next = 0.0
        self._lock: asyncio.Lock | None = None
        self._loop = None

    async def wait(self) -> None:
        loop = asyncio.get_running_loop()
        if self._lock is None or self._loop is not loop:
            self._lock, self._loop = asyncio.Lock(), loop
        async with self._lock:
            now = time.monotonic()
            gap = stats["slow"] / max(0.05, float(self.rps()))
            at = max(now, self._next)
            self._next = at + gap
        if at > now:
            await asyncio.sleep(at - now)


_limits = {"data": _Limiter(lambda: settings.SCAN_RPS), "gamma": _Limiter(lambda: settings.GAMMA_RPS)}
_client = None


def _http():
    global _client
    if _client is None:
        _client = httpx.AsyncClient(timeout=30, headers={"User-Agent": "polymarket-wallet-scanner/8.0"})
    return _client


async def _transport(url: str, params):
    """Один GET → (код, заголовки, JSON или None). В тестах подменяется."""
    r = await _http().get(url, params=params)
    try:
        body = r.json()
    except ValueError:
        body = None
    return r.status_code, dict(r.headers), body


transport = _transport
sleep = asyncio.sleep


def _retry_after(headers: dict) -> float | None:
    for k, v in (headers or {}).items():
        if k.lower() == "retry-after":
            try:
                return max(1.0, float(v))
            except (TypeError, ValueError):
                return None
    return None


async def get_json(url: str, params, service: str = "data", tries: int = 6):
    """GET с ограничителем и повторами. 400/404 — сразу ApiError (повтор не поможет)."""
    delay = 2.0
    status, body = 0, None
    for _ in range(tries):
        await _limits[service].wait()
        stats["calls"] += 1
        try:
            status, headers, body = await transport(url, params)
            err = f"HTTP {status}"
        except Exception as exc:  # noqa: BLE001 — сеть: повторяем
            status, headers, body = 0, {}, None
            err = f"{type(exc).__name__}: {exc}"
        if status == 200:
            stats["last_ok"] = time.time()
            if stats["slow"] > 1.0:
                stats["slow"] = max(1.0, stats["slow"] * 0.98)       # потихоньку возвращаем скорость
            return body
        stats["errors"] += 1
        stats["last_error"] = f"{url.rsplit('/', 1)[-1]}: {err}"[:200]
        stats["last_error_ts"] = time.time()
        if status in (400, 404, 410, 422):
            raise ApiError(status, body)
        if status == 429:
            stats["r429"] += 1
            stats["slow"] = min(8.0, stats["slow"] * 1.5)
        wait = _retry_after(headers) or delay
        await sleep(min(120.0, wait))
        delay = min(60.0, delay * 2)
    raise ApiError(status, body)


def iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _rows(body) -> tuple[list, dict]:
    """v2: {data: [...], pagination: {...}}; на всякий случай — и голый список (v1)."""
    if isinstance(body, list):
        return body, {}
    if isinstance(body, dict):
        data = body.get("data")
        return (data if isinstance(data, list) else []), (body.get("pagination") or {})
    return [], {}


# ------------------------------------------------------------------ Gamma ----

async def closed_markets(t0: float, t1: float, page: int = 100, max_pages: int = 30,
                         closed: str = "true") -> list[dict]:
    """Рынки с endDate в [t0, t1): закрытые (closed="true") или ещё нет ("false"). Границы с запасом в секунду:
    рынки кончаются ровно на t0, а включает ли Gamma границу — не написано (лишнее отсекает разбор слага)."""
    out = []
    for k in range(max_pages):
        params = [("closed", closed), ("end_date_min", iso(t0 - 1)), ("end_date_max", iso(t1 - 1)),
                  ("limit", str(page)), ("offset", str(k * page))]
        rows, _ = _rows(await get_json(f"{settings.GAMMA_HOST}/markets", params, service="gamma"))
        out += [r for r in rows if isinstance(r, dict)]
        if len(rows) < page:
            break
    return out


async def markets_by(field: str, values: list[str], chunk: int = 50,
                     closed: tuple = ("true", "false")) -> list[dict]:
    """Рынки по слагам (field="slug") или condition id (field="condition_ids"): закрытые и/или открытые."""
    out = []
    for i in range(0, len(values), chunk):
        part = values[i:i + chunk]
        for closed_ in closed:
            params = [("closed", closed_), ("limit", str(len(part) * 2))] + [(field, v) for v in part]
            rows, _ = _rows(await get_json(f"{settings.GAMMA_HOST}/markets", params, service="gamma"))
            out += [r for r in rows if isinstance(r, dict)]
    return out


# -------------------------------------------------------------- Data API ----

def _f(row: dict, *names, default=None):
    for n in names:
        v = row.get(n)
        if v is not None:
            return v
    return default


def epoch(v) -> int | None:
    """Время: число (секунды или миллисекунды) или строка (число или ISO) → секунды Unix."""
    if v is None or v == "":
        return None
    if isinstance(v, str):
        try:
            v = float(v)
        except ValueError:
            try:
                d = datetime.fromisoformat(v.strip().replace("Z", "+00:00"))
            except ValueError:
                return None
            if d.tzinfo is None:
                d = d.replace(tzinfo=timezone.utc)
            return int(d.timestamp())
    try:
        v = float(v)
    except (TypeError, ValueError):
        return None
    return int(v / 1000 if v > 1e12 else v)


_OUTCOME_IDX = {"up": 0, "yes": 0, "down": 1, "no": 1}


def norm_trade(row: dict) -> dict | None:
    """Строка сделки v2 (snake_case; на всякий случай и camelCase v1) → единый вид."""
    try:
        w = str(_f(row, "proxy_wallet", "proxyWallet", default="")).lower()
        cid = str(_f(row, "condition_id", "conditionId", default=""))
        outcome = str(_f(row, "outcome", default="") or "")
        oi = _f(row, "outcome_index", "outcomeIndex", default=None)
        oi = int(oi) if oi is not None else 999
        if oi not in (0, 1):
            oi = _OUTCOME_IDX.get(outcome.strip().lower(), 999)
        side = str(_f(row, "side", default="")).upper()
        price = float(_f(row, "price", default=0))
        size = float(_f(row, "size", default=0))
        ts = epoch(_f(row, "timestamp", "block_timestamp", default=None))
    except (TypeError, ValueError):
        return None
    if not w or not cid or oi not in (0, 1) or side not in ("BUY", "SELL") or size <= 0 or not 0 < price < 1 \
            or not ts:
        return None
    return dict(wallet=w, cid=cid, oi=oi, side=side, price=price, size=size, ts=ts, outcome=outcome,
                slug=str(_f(row, "slug", default="") or ""),
                tx=str(_f(row, "transaction_hash", "transactionHash", default="") or ""),
                name=str(_f(row, "name", default="") or ""), pseudonym=str(_f(row, "pseudonym", default="") or ""))


def _trade_params(conditions, user, taker_only, min_usd, start, end) -> list:
    params = [("limit", "1000"), ("taker_only", "true" if taker_only else "false")]
    if conditions:
        params.append(("condition", ",".join(conditions)))
    if user:
        params.append(("user", user))
    if min_usd > 0:
        params += [("filter_type", "CASH"), ("filter_amount", f"{min_usd:g}")]
    if start:
        params.append(("start", str(int(start))))
    if end:
        params.append(("end", str(int(end))))
    return params


async def trade_pages(conditions: list[str] | None = None, user: str | None = None, taker_only: bool = True,
                      min_usd: float = 0.0, start: int | None = None, end: int | None = None, max_pages: int = 200,
                      status: dict | None = None):
    """Сделки страницами (строки в едином виде) — чтобы не держать в памяти сотни тысяч строк. Фильтры
    повторяем на каждой странице (так велит API v2); конец — только когда next_cursor пустой (пустая или
    неполная страница концом не считается). status["full"] — дочитали ли до конца."""
    st = status if status is not None else {}
    st["full"], st["pages"] = False, 0
    params = _trade_params(conditions, user, taker_only, min_usd, start, end)
    cursor = None
    for _ in range(max_pages):
        p = params + ([("cursor", cursor)] if cursor else [])
        rows, pag = _rows(await get_json(f"{settings.DATA_API_HOST}/v2/trades", p))
        st["pages"] += 1
        cursor = pag.get("next_cursor")
        last = not cursor or pag.get("has_more") is False
        if last:
            st["full"] = True
        yield [t for t in (norm_trade(r) if isinstance(r, dict) else None for r in rows) if t]
        if last:
            return


async def trades(conditions: list[str] | None = None, user: str | None = None, taker_only: bool = True,
                 min_usd: float = 0.0, start: int | None = None, end: int | None = None,
                 max_pages: int = 200, keep=None) -> tuple[list[dict], bool]:
    """Сделки по рынкам (до 20) или по кошельку → (строки в едином виде, дочитали ли до конца).
    keep(строка) → False — строку не хранить (например, не крипто Up/Down)."""
    out, st = [], {}
    async for page in trade_pages(conditions, user, taker_only, min_usd, start, end, max_pages, st):
        out += [t for t in page if keep is None or keep(t)]
    return out, bool(st.get("full"))


def parse_list(v) -> list:
    """В Gamma списки приходят строкой JSON: '["Up", "Down"]'."""
    if isinstance(v, str):
        try:
            v = json.loads(v)
        except ValueError:
            return []
    return list(v) if isinstance(v, (list, tuple)) else []
