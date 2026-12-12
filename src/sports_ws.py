"""
Счёт живых матчей из Sports WebSocket Polymarket (wss://sports-api.polymarket.com/ws).

Подписка не нужна — сервер шлёт все обновления; на текстовый «ping» отвечаем «pong». Пишем только киберспорт
(leagueAbbreviation или начало slug из ESPORTS_CODES) и только изменения (счёт/карта/статус). Пример счёта CS2:
"000-000|2-0|Bo3", карта "2/3". Нужен, чтобы потом связать движение цены с выигранными картами.
"""
from __future__ import annotations
import asyncio
import json
import logging

from config import settings
from src import storage
from src.util import now

log = logging.getLogger("esports.ws")

STATE: dict = {"connected": False, "msgs": 0, "esports": 0, "written": 0, "last": 0.0, "error": "", "reconnects": 0}
LAST: dict = {}          # slug → последнее сообщение (для экрана «сейчас в игре»)


def handle(raw) -> int:
    """Разбор одного кадра. Возвращает число записанных строк."""
    if isinstance(raw, (bytes, bytearray)):
        raw = raw.decode("utf-8", errors="ignore")
    try:
        msg = json.loads(raw)
    except (ValueError, TypeError):
        return 0
    items = msg if isinstance(msg, list) else [msg]
    written = 0
    for it in items:
        if not isinstance(it, dict):
            continue
        if isinstance(it.get("payload"), dict):
            it = it["payload"]
        STATE["msgs"] += 1
        league = str(it.get("leagueAbbreviation") or "").lower()
        slug = str(it.get("slug") or "")
        if league not in settings.ESPORTS_CODES and slug.split("-")[0].lower() not in settings.ESPORTS_CODES:
            continue
        STATE["esports"] += 1
        row = {"ts": now(), "game_id": str(it.get("gameId") or ""), "slug": slug, "league": league,
               "status": str(it.get("status") or ""), "score": str(it.get("score") or ""),
               "period": str(it.get("period") or ""), "elapsed": str(it.get("elapsed") or ""),
               "live": 1 if it.get("live") else 0, "ended": 1 if it.get("ended") else 0,
               "home": str(it.get("homeTeam") or ""), "away": str(it.get("awayTeam") or "")}
        key = slug or row["game_id"]
        prev = LAST.get(key)
        sig = (row["status"], row["score"], row["period"], row["live"], row["ended"])
        if prev is not None and prev.get("_sig") == sig:
            continue
        row["_sig"] = sig
        LAST[key] = row
        storage.add_score({k: v for k, v in row.items() if k != "_sig"})
        written += 1
    STATE["written"] += written
    STATE["last"] = now()
    return written


async def run_forever() -> None:
    if not settings.SPORTS_WS_ON:
        return
    try:
        import websockets
    except ImportError:
        STATE["error"] = "нет модуля websockets"
        return
    backoff = 2.0
    while True:
        try:
            async with websockets.connect(settings.SPORTS_WS_URL, ping_interval=None, close_timeout=5,
                                          max_size=2 ** 22) as ws:
                STATE["connected"], STATE["error"] = True, ""
                backoff = 2.0
                async for raw in ws:
                    txt = raw.decode("utf-8", "ignore") if isinstance(raw, (bytes, bytearray)) else str(raw)
                    if txt.strip().lower() == "ping":
                        await ws.send("pong")
                        continue
                    try:
                        handle(txt)
                    except Exception as exc:  # noqa: BLE001 — кривой кадр не роняет поток
                        STATE["error"] = f"кадр: {exc}"[:200]
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            STATE["error"] = f"{type(exc).__name__}: {exc}"[:200]
        STATE["connected"] = False
        STATE["reconnects"] += 1
        await asyncio.sleep(backoff)
        backoff = min(backoff * 2, 120.0)
