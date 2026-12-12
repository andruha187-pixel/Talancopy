"""
Gamma API: поиск киберспортивных событий (закрытых — для истории, открытых — для живых матчей) и рынков.

Источники: тег `esports` и теги игр из /sports (cs2, lol, dota2, val…). Общие теги, которые есть у многих видов
спорта (например, «Sports»), отбрасываем — иначе потянем весь спорт.
"""
from __future__ import annotations
import logging
from collections import Counter

from config import settings
from src import classify
from src.net import ApiError, api
from src.util import iso, now, parse_ts

log = logging.getLogger("esports.gamma")

RESOLUTION_HINTS = ("hltv", "lolesports", "liquipedia", "vlr.gg", "dotabuff", "esl", "blast", "pgl", "riot",
                    "valorant", "dota2.com", "faceit", "gol.gg", "bo3.gg")
LAST: dict = {"sports": [], "tags": {}, "sources": {}, "error": ""}


def _url(path: str) -> str:
    return settings.GAMMA_URL.rstrip("/") + path


async def get_sports() -> list:
    data = await api.get(_url("/sports"))
    if isinstance(data, dict):
        data = data.get("data") or data.get("sports") or []
    return data if isinstance(data, list) else []


def esports_tags(sports: list, codes: list) -> dict:
    """{tag_id: код игры} — теги киберспортивных игр без общих (встречаются у 3+ видов спорта)."""
    freq: Counter = Counter()
    per: list[tuple[str, list[str], str]] = []
    for s in sports:
        if not isinstance(s, dict):
            continue
        tags = [t.strip() for t in str(s.get("tags") or "").split(",") if t.strip()]
        freq.update(set(tags))
        per.append((str(s.get("sport") or "").lower(), tags, str(s.get("resolution") or "").lower()))
    out: dict = {}
    for code, tags, res in per:
        is_es = code in codes or any(h in res for h in RESOLUTION_HINTS)
        if not is_es:
            continue
        for t in tags:
            if freq[t] < 3:
                out[t] = code
    return out


async def iter_events(params: dict, max_pages: int = 400, page: int = 100):
    """Страницы /events. Сдвиг — на фактическое число событий (если сервер режет limit), стоп — пустая страница
    или страница без новых событий (если сервер игнорирует offset)."""
    offset = 0
    seen: set = set()
    for _ in range(max_pages):
        p = dict(params)
        p["limit"], p["offset"] = page, offset
        data = await api.get(_url("/events"), p)
        if isinstance(data, dict):
            data = data.get("data") or data.get("events") or []
        if not data:
            return
        new = 0
        for ev in data:
            if not isinstance(ev, dict):
                continue
            eid = str(ev.get("id") or id(ev))
            if eid in seen:
                continue
            seen.add(eid)
            new += 1
            yield ev
        if new == 0:
            return
        offset += len(data)


_src_cache: dict = {"ts": 0.0, "src": None}


async def _sources() -> list[tuple[str, str]]:
    """Тег esports + теги игр из /sports (кэш на час)."""
    if _src_cache["src"] is not None and now() - _src_cache["ts"] < 3600:
        return list(_src_cache["src"])
    src = [("tag_slug", settings.ESPORTS_TAG_SLUG)] if settings.ESPORTS_TAG_SLUG else []
    try:
        sports = await get_sports()
        tags = esports_tags(sports, settings.ESPORTS_CODES)
        LAST["sports"] = [str(s.get("sport")) for s in sports if isinstance(s, dict)]
        LAST["tags"] = tags
        src += [("tag_id", t) for t in sorted(tags)]
        _src_cache.update(ts=now(), src=list(src))
    except ApiError as exc:
        LAST["error"] = f"/sports: {exc}"
        log.warning("Gamma /sports не прочитан: %s", exc)
    return src


async def discover(days: float, closed: bool, on_event, stop=None) -> dict:
    """Проходит события по всем источникам; для каждого нового события вызывает await on_event(ev, источник).
    closed=True — только закрытые за последние `days` дней; False — открытые (живые и будущие)."""
    since = now() - days * 86400
    seen: set = set()
    stats: dict = {}
    for key, val in await _sources():
        base = {key: val, "closed": "true" if closed else "false"}
        if closed:
            base["end_date_min"] = iso(since - 2 * 86400)
        n = 0
        try:
            gen = iter_events(base, max_pages=400 if closed else 15)
            try:
                async for ev in gen:
                    if stop is not None and stop():
                        return stats
                    n += await _one(ev, key, val, since if closed else None, seen, on_event)
            except ApiError as exc:
                if closed and 400 <= exc.status < 500 and "end_date_min" in base:
                    base.pop("end_date_min")       # фильтр по дате не принят — фильтруем сами
                    async for ev in iter_events(base, max_pages=400):
                        if stop is not None and stop():
                            return stats
                        n += await _one(ev, key, val, since, seen, on_event)
                else:
                    raise
        except ApiError as exc:
            LAST["error"] = f"{key}={val}: {exc}"
            log.warning("Gamma events %s=%s: %s", key, val, exc)
        stats[f"{key}={val}"] = n
    LAST["sources"] = stats
    return stats


async def _one(ev: dict, key: str, val: str, since: float | None, seen: set, on_event) -> int:
    eid = str(ev.get("id") or "")
    if not eid or eid in seen:
        return 0
    seen.add(eid)
    if key == "tag_id" and not classify.is_esports_event(ev, settings.ESPORTS_CODES):
        return 0
    if since is not None:
        ts = parse_ts(ev.get("startTime")) or parse_ts(ev.get("endDate"))
        if ts and ts < since:
            return 0
    await on_event(ev, f"{key}={val}")
    return 1


async def get_market(mid: str) -> dict | None:
    try:
        data = await api.get(_url(f"/markets/{mid}"))
    except ApiError as exc:
        if exc.status != 404:
            raise
        data = await api.get(_url("/markets"), {"id": mid})
    if isinstance(data, list):
        return data[0] if data else None
    if isinstance(data, dict) and isinstance(data.get("data"), list):
        return data["data"][0] if data["data"] else None
    return data if isinstance(data, dict) else None
