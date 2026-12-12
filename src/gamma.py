"""
Gamma API: поиск киберспортивных событий (закрытых — для истории, открытых — для живых матчей) и рынков.

Источники: тег `esports` и основные теги игр из /sports (только виды спорта с тегом Esports = 64).
Страницы — через /events/keyset (курсор): обычный /events режет offset («offset too large»). Окно по времени
начала матча — start_time_min / start_time_max, так что фьючерсы («кто выиграет сезон») не тянем.
"""
from __future__ import annotations
import logging
from collections import Counter

from config import settings
from src import classify
from src.net import ApiError, api
from src.util import iso, now, parse_ts

log = logging.getLogger("esports.gamma")

ESPORTS_TAG_ID = "64"
GENERIC_TAGS = {"1", ESPORTS_TAG_ID}
LAST: dict = {"sports": [], "tags": {}, "sources": {}, "error": "", "paging": ""}


def _url(path: str) -> str:
    return settings.GAMMA_URL.rstrip("/") + path


async def get_sports() -> list:
    data = await api.get(_url("/sports"))
    if isinstance(data, dict):
        data = data.get("data") or data.get("sports") or []
    return data if isinstance(data, list) else []


def esports_tags(sports: list, codes: list) -> dict:
    """{tag_id: код игры}: виды спорта с тегом Esports (64) или с кодом из списка; берём primaryTagId,
    а если его нет — теги, которые есть не больше чем у двух видов спорта (общие вроде «Sports» отбрасываем)."""
    freq: Counter = Counter()
    rows = []
    for s in sports:
        if not isinstance(s, dict):
            continue
        tags = [t.strip() for t in str(s.get("tags") or "").split(",") if t.strip()]
        freq.update(set(tags))
        rows.append((str(s.get("sport") or "").lower(), tags, str(s.get("primaryTagId") or "").strip()))
    out: dict = {}
    for code, tags, prim in rows:
        if ESPORTS_TAG_ID not in tags and code not in codes:
            continue
        if prim and prim not in GENERIC_TAGS:
            out[prim] = code
            continue
        for t in tags:
            if t not in GENERIC_TAGS and freq[t] < 3:
                out[t] = code
    return out


def _events_of(data) -> tuple[list, str | None]:
    if isinstance(data, list):
        return data, None
    if isinstance(data, dict):
        evs = data.get("events")
        if evs is None:
            evs = data.get("data") or []
        return (evs if isinstance(evs, list) else []), (data.get("next_cursor") or None)
    return [], None


async def _iter_keyset(params: dict, max_pages: int):
    cursor = None
    for _ in range(max_pages):
        p = dict(params)
        p["limit"] = 100
        if cursor:
            p["after_cursor"] = cursor
        evs, cursor = _events_of(await api.get(_url("/events/keyset"), p))
        for ev in evs:
            if isinstance(ev, dict):
                yield ev
        if not cursor or not evs:
            return


async def _iter_offset(params: dict, max_pages: int, page: int = 100):
    """Старый способ: /events с offset. Сервер ограничивает глубину — на «offset too large» просто останавливаемся."""
    offset = 0
    seen: set = set()
    for _ in range(max_pages):
        p = dict(params)
        p["limit"], p["offset"] = page, offset
        try:
            data = await api.get(_url("/events"), p)
        except ApiError as exc:
            if exc.status == 422 and "offset" in (exc.body or "").lower():
                LAST["paging"] = "offset упёрся в предел"
                return
            raise
        evs, _ = _events_of(data)
        if not evs:
            return
        new = 0
        for ev in evs:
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
        offset += len(evs)


async def iter_events(params: dict, max_pages: int = 400):
    """Все страницы событий: курсором через /events/keyset; если он недоступен (404/405/501/503) — по offset."""
    try:
        async for ev in _iter_keyset(params, max_pages):
            yield ev
        LAST["paging"] = "keyset"
        return
    except ApiError as exc:
        if exc.status not in (404, 405, 501, 503):
            raise
        LAST["paging"] = f"keyset недоступен ({exc.status}) — offset"
    async for ev in _iter_offset(params, max_pages):
        yield ev


_src_cache: dict = {"ts": 0.0, "src": None}


async def _sources() -> list[tuple[str, str]]:
    """Тег esports + основные теги игр из /sports (кэш на час)."""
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


async def discover(days: float, closed: bool, on_event, stop=None, window: tuple | None = None,
                   only_slug: bool = False) -> dict:
    """Проходит события по всем источникам; для каждого нового события вызывает await on_event(ev, источник).
    closed=True — закрытые матчи, начавшиеся за последние `days` дней;
    closed=False — открытые матчи с началом в окне window=(от, до) (None — без границы)."""
    t = now()
    if closed:
        tmin, tmax = t - days * 86400, None
    else:
        tmin, tmax = window if window is not None else (None, None)
    seen: set = set()
    stats: dict = {}
    sources = await _sources()
    if only_slug:
        sources = [x for x in sources if x[0] == "tag_slug"] or sources
    for key, val in sources:
        base = {key: val, "closed": "true" if closed else "false"}
        if tmin:
            base["start_time_min"] = iso(tmin)
        if tmax:
            base["start_time_max"] = iso(tmax)
        pages = 400 if (closed or tmin or tmax) else 15
        n = 0
        try:
            async for ev in iter_events(base, max_pages=pages):
                if stop is not None and stop():
                    return stats
                n += await _one(ev, key, val, tmin if closed else None, seen, on_event)
            if closed and n == 0 and key == "tag_slug":
                # фильтр по времени начала не сработал — пробуем по дате окончания и фильтруем сами
                alt = {key: val, "closed": "true", "end_date_min": iso(tmin - 2 * 86400)}
                async for ev in iter_events(alt, max_pages=pages):
                    if stop is not None and stop():
                        return stats
                    n += await _one(ev, key, val, tmin, seen, on_event)
        except ApiError as exc:
            LAST["error"] = f"{key}={val}: {exc}"[:300]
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
