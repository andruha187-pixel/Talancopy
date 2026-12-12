"""
HTTP к публичным API Polymarket: пауза между запросами к одному хосту, повторы при 429/5xx/обрывах.

Ключей нет — только чтение. Для тестов транспорт подменяется: net.api.transport = async (method, url, params, body)
→ (status, headers, text).
"""
from __future__ import annotations
import asyncio
import json
import logging
import random
import time
from urllib.parse import urlparse

log = logging.getLogger("esports.net")

# минимальная пауза между запросами к хосту, секунды (публичные лимиты не опубликованы — держимся скромно)
HOST_GAP = {
    "gamma-api.polymarket.com": 0.25,
    "data-api.polymarket.com": 0.22,
    "clob.polymarket.com": 0.12,
}
DEFAULT_GAP = 0.25


class ApiError(Exception):
    def __init__(self, status: int, url: str, body: str):
        super().__init__(f"HTTP {status} {url}: {body[:300]}")
        self.status, self.url, self.body = status, url, body


class Api:
    def __init__(self):
        self.transport = None           # тесты подставляют свою функцию
        self._client = None
        self._locks: dict[str, asyncio.Lock] = {}
        self._last: dict[str, float] = {}
        self._gap: dict[str, float] = {}         # текущая пауза по хосту: растёт после 429, медленно падает
        self.calls = 0
        self.errors = 0
        self.last_error = ""
        self.sleep = asyncio.sleep       # тесты подменяют, чтобы не ждать

    async def _httpx_send(self, method: str, url: str, params, body):
        import httpx  # импорт здесь: модуль грузится и без httpx (тесты)
        if self._client is None:
            self._client = httpx.AsyncClient(timeout=httpx.Timeout(25.0, connect=10.0),
                                             headers={"User-Agent": "esports-research/1.0",
                                                      "Accept": "application/json"},
                                             follow_redirects=True)
        if method == "GET":
            r = await self._client.get(url, params=params)
        else:
            r = await self._client.post(url, params=params, json=body)
        return r.status_code, dict(r.headers), r.text

    async def _wait_turn(self, host: str):
        lock = self._locks.setdefault(host, asyncio.Lock())
        async with lock:
            gap = self._gap.get(host) or HOST_GAP.get(host, DEFAULT_GAP)
            wait = self._last.get(host, 0.0) + gap - time.monotonic()
            if wait > 0:
                await self.sleep(wait)
            self._last[host] = time.monotonic()

    async def request(self, method: str, url: str, params=None, body=None, tries: int = 6):
        host = urlparse(url).netloc
        send = self.transport or self._httpx_send
        last_exc = None
        for attempt in range(tries):
            await self._wait_turn(host)
            self.calls += 1
            try:
                status, headers, text = await send(method, url, params, body)
            except Exception as exc:  # noqa: BLE001 — сеть/таймаут: повторяем
                last_exc = exc
                self.errors += 1
                self.last_error = f"{type(exc).__name__}: {exc}"[:300]
                await self.sleep(min(60.0, 1.5 * 2 ** attempt) + random.random())
                continue
            base = HOST_GAP.get(host, DEFAULT_GAP)
            if status == 429:
                self._gap[host] = min(5.0, (self._gap.get(host) or base) * 1.5 + 0.1)
            elif status < 400:
                self._gap[host] = max(base, (self._gap.get(host) or base) * 0.98)
            if status == 429 or status >= 500:
                self.errors += 1
                self.last_error = f"HTTP {status} {url}"
                ra = None
                for k, v in (headers or {}).items():
                    if k.lower() == "retry-after":
                        try:
                            ra = float(v)
                        except ValueError:
                            ra = None
                delay = ra if ra is not None else min(90.0, 2.0 * 2 ** attempt)
                await self.sleep(delay + random.random())
                last_exc = ApiError(status, url, text or "")
                continue
            if status >= 400:
                self.errors += 1
                self.last_error = f"HTTP {status} {url}: {(text or '')[:120]}"
                raise ApiError(status, url, text or "")
            if not text:
                return None
            try:
                return json.loads(text)
            except ValueError as exc:
                raise ApiError(status, url, "не JSON: " + text[:200]) from exc
        if isinstance(last_exc, ApiError):
            raise last_exc
        raise ApiError(0, url, f"нет ответа: {last_exc}")

    async def get(self, url: str, params=None, tries: int = 6):
        return await self.request("GET", url, params=params, tries=tries)

    async def post(self, url: str, body, tries: int = 4):
        return await self.request("POST", url, body=body, tries=tries)

    async def close(self):
        if self._client is not None:
            try:
                await self._client.aclose()
            except Exception:  # noqa: BLE001
                pass
            self._client = None


api = Api()
