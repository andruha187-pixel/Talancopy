"""
Разбор событий и рынков Gamma: какая игра, какой это рынок (матч целиком / отдельная карта / прочее), формат BoN,
время начала, итог. API бывает «плоским» и «вложенным» (market.sports.gameStartTime) — читаем оба.
"""
from __future__ import annotations
import re

from src.util import fnum, parse_list, parse_ts

CODE_GAME = {
    "cs2": "CS2", "csgo": "CS2", "cs": "CS2", "counter-strike": "CS2", "counterstrike": "CS2", "counter-strike-2": "CS2",
    "lol": "LoL", "league-of-legends": "LoL", "leagueoflegends": "LoL",
    "dota2": "Dota2", "dota-2": "Dota2", "dota": "Dota2",
    "val": "Valorant", "valorant": "Valorant",
    "ow": "Overwatch", "overwatch": "Overwatch",
    "r6": "R6", "r6siege": "R6", "rainbow-six": "R6", "rainbow-six-siege": "R6",
    "rl": "RocketLeague", "rocketleague": "RocketLeague", "rocket-league": "RocketLeague",
    "cod": "CoD", "codmw": "CoD", "call-of-duty": "CoD",
    "sc2": "SC2", "starcraft": "SC2", "starcraft-2": "SC2",
    "mlbb": "MLBB", "mobile-legends": "MLBB", "hok": "HoK", "kog": "HoK", "honor-of-kings": "HoK",
    "pubg": "PUBG", "apex": "Apex",
}
TITLE_GAME = [
    (r"counter[- ]?strike|\bcs2\b|\bcs:?go\b", "CS2"),
    (r"league of legends|\blol\b", "LoL"),
    (r"\bdota\b|dota ?2", "Dota2"),
    (r"valorant", "Valorant"),
    (r"overwatch", "Overwatch"),
    (r"rainbow six|\br6\b", "R6"),
    (r"rocket league", "RocketLeague"),
    (r"call of duty", "CoD"),
    (r"starcraft", "SC2"),
    (r"mobile legends|\bmlbb\b", "MLBB"),
    (r"honor of kings", "HoK"),
    (r"\bpubg\b", "PUBG"),
]
# пропсы по groupItemTitle / sportsMarketType (там нет названий команд и турниров — можно широко)
PROP_RE = re.compile(
    r"\b(kills?|first blood|odd|even|rounds?|towers?|dragons?|barons?|roshan|pistol|aces?|inhibitors?|barracks|"
    r"player|mvp|headshots?|duration|length|first to|correct score|exact score|knife)\b")
# пропсы по тексту вопроса — только однозначные слова (в названии турнира бывает «Round 3», «Swiss Round»)
STRONG_PROP_RE = re.compile(
    r"\b(total kills|first blood|odd/even|pistol round|roshan|first dragon|first baron|first tower|inhibitor|"
    r"barracks|mvp|headshots?|correct score|exact score|knife round)\b")
HANDICAP_RE = re.compile(r"handicap|spread|[+-]\d+\.5\b")
MAP_RE = re.compile(r"\b(?:map|game)\s*#?\s*(\d{1,2})\b")
MAP_SLUG_RE = re.compile(r"(?:map|game)-?(\d{1,2})(?:-|$)")
BO_RE = re.compile(r"\bbo\s?([1-7])\b|best of ([1-7])")
WINNER_KINDS = ("match", "map")


def mget(m: dict, key: str):
    """Поле рынка: сначала плоское, потом во вложенных блоках (sports / trading / state / market)."""
    if key in m and m[key] not in (None, ""):
        return m[key]
    for block in ("sports", "trading", "state", "market", "pricing", "tokens"):
        sub = m.get(block)
        if isinstance(sub, dict) and sub.get(key) not in (None, ""):
            return sub[key]
    return None


def detect_game(slug: str | None, title: str | None, tags=None) -> str:
    s = (slug or "").lower()
    if s:
        first = s.split("-")[0]
        if first in CODE_GAME:
            return CODE_GAME[first]
        for code, game in CODE_GAME.items():
            if "-" in code and s.startswith(code + "-"):
                return game
    for t in tags or []:
        if isinstance(t, dict):
            for k in ("slug", "label"):
                v = str(t.get(k) or "").lower().strip().replace(" ", "-")
                if v in CODE_GAME:
                    return CODE_GAME[v]
    text = (title or "").lower()
    for pat, game in TITLE_GAME:
        if re.search(pat, text):
            return game
    return "other"


def is_esports_event(ev: dict, codes: list) -> bool:
    slug = str(ev.get("slug") or "").lower()
    if slug.split("-")[0] in codes:
        return True
    for t in ev.get("tags") or []:
        if isinstance(t, dict) and str(t.get("slug") or "").lower() in ("esports", "e-sports", *codes):
            return True
    return detect_game(slug, ev.get("title"), ev.get("tags")) != "other"


def detect_bo(*texts) -> int | None:
    for t in texts:
        mm = BO_RE.search(str(t or "").lower())
        if mm:
            return int(mm.group(1) or mm.group(2))
    return None


def _meta(ev: dict) -> dict:
    md = ev.get("eventMetadata")
    return md if isinstance(md, dict) else {}


def tier_of(ev: dict) -> int | None:
    """Уровень турнира из eventMetadata.leagueTier (1 — топ … 5 — низший)."""
    v = str(_meta(ev).get("leagueTier") or "").strip()
    return int(v) if v.isdigit() else None


def league_of(ev: dict) -> str:
    lg = str(_meta(ev).get("league") or "").strip()
    if lg:
        return lg[:48]
    title = str(ev.get("title") or "")
    if " - " in title:
        return title.rsplit(" - ", 1)[1].strip()[:48]
    ser = ev.get("series")
    if isinstance(ser, list) and ser and isinstance(ser[0], dict):
        return str(ser[0].get("title") or ser[0].get("slug") or "")[:48]
    return str(ev.get("seriesSlug") or "")[:48]


def classify_market(m: dict) -> tuple[str, int | None]:
    """('match'|'map'|'yesno'|'total'|'handicap'|'prop'|<sportsMarketType>|'other', номер карты)."""
    outs = [str(x).strip().lower() for x in parse_list(mget(m, "outcomes"))]
    if len(outs) != 2:
        return "other", None
    if set(outs) == {"yes", "no"}:
        return "yesno", None
    if set(outs) <= {"over", "under"}:
        return "total", None
    if set(outs) <= {"odd", "even"}:
        return "prop", None
    smt = str(mget(m, "sportsMarketType") or "").lower()
    q = str(mget(m, "question") or "")
    git = str(mget(m, "groupItemTitle") or "")
    slug = str(mget(m, "slug") or "").lower()
    text = f"{q} {git}".lower()
    if "handicap" in smt or "spread" in smt or HANDICAP_RE.search(text):
        return "handicap", None
    if "total" in smt or re.search(r"\btotal\b|over/under|\bo/u\b", text):
        return "total", None
    if PROP_RE.search(f"{git} {smt.replace('_', ' ')}".lower()) or STRONG_PROP_RE.search(q.lower()):
        return "prop", None
    mm = MAP_RE.search(text) or MAP_SLUG_RE.search(slug)
    if mm:
        return "map", int(mm.group(1))
    if smt in ("child_moneyline", "map_winner", "game_winner"):
        return "map", None
    if smt in ("", "moneyline", "match_winner", "series_winner", "winner"):
        return "match", None
    return smt or "other", None


def payouts(m: dict) -> tuple[float | None, float | None]:
    """Итог закрытого рынка: (выплата исходу 0, исходу 1) — 1/0, 0/1 или 0.5/0.5 (отмена). Иначе (None, None)."""
    closed = mget(m, "closed")
    prices = [fnum(x) for x in parse_list(mget(m, "outcomePrices"))]
    if len(prices) != 2 or prices[0] is None or prices[1] is None:
        return None, None
    a, b = prices
    if not (closed is True or str(closed).lower() == "true"):
        return None, None
    if a >= 0.99 and b <= 0.01:
        return 1.0, 0.0
    if b >= 0.99 and a <= 0.01:
        return 0.0, 1.0
    if abs(a - 0.5) < 0.02 and abs(b - 0.5) < 0.02:
        return 0.5, 0.5
    return None, None


def tokens(m: dict) -> tuple[list[str], list[str]]:
    """(clobTokenIds, positionIds) — для v1-рынков токены стакана в clobTokenIds, для v2 — positionIds."""
    clob = [str(x) for x in parse_list(mget(m, "clobTokenIds"))]
    pos = [str(x) for x in parse_list(mget(m, "positionIds"))]
    return clob, pos


def start_ts(m: dict, ev: dict | None = None) -> int | None:
    for key in ("gameStartTime", "eventStartTime"):
        ts = parse_ts(mget(m, key))
        if ts:
            return ts
    if ev:
        for key in ("startTime", "eventStartTime"):
            ts = parse_ts(ev.get(key))
            if ts:
                return ts
    return None


def fee_of(m: dict) -> tuple[float | None, float | None]:
    fs = mget(m, "feeSchedule")
    if not isinstance(fs, dict):
        return None, None
    rate, expo = fnum(fs.get("rate")), fnum(fs.get("exponent"))
    if rate is not None and rate > 1:                 # вдруг в процентах или б.п.
        rate = rate / 100.0 if rate <= 100 else rate / 10000.0
    if rate is not None and not (0 <= rate <= 0.25):
        rate = None
    if expo is not None and not (0 < expo <= 3):
        expo = None
    return rate, expo


def event_row(ev: dict, source: str = "") -> dict:
    return {
        "id": str(ev.get("id") or ""),
        "slug": str(ev.get("slug") or ""),
        "title": str(ev.get("title") or "")[:200],
        "game": detect_game(ev.get("slug"), ev.get("title"), ev.get("tags")),
        "league": league_of(ev),
        "start_ts": parse_ts(ev.get("startTime")) or None,
        "end_ts": parse_ts(ev.get("endDate")) or None,
        "finished_ts": parse_ts(ev.get("finishedTimestamp")) or None,
        "closed": 1 if ev.get("closed") in (True, "true", "True") else 0,
        "tags": ",".join(str(t.get("slug") or "") for t in (ev.get("tags") or []) if isinstance(t, dict))[:300],
        "source": source,
        "tier": tier_of(ev),
        "game_id": str(ev.get("gameId") or ""),
    }


def market_row(ev: dict, m: dict, ev_game: str | None = None) -> dict | None:
    cid = str(mget(m, "conditionId") or mget(m, "condition_id") or "")
    if not cid:
        return None
    kind, map_no = classify_market(m)
    outs = [str(x) for x in parse_list(mget(m, "outcomes"))]
    clob, pos = tokens(m)
    p0, p1 = payouts(m)
    rate, expo = fee_of(m)
    vol = fnum(mget(m, "volumeNum")) or fnum(mget(m, "volume")) or 0.0
    q = str(mget(m, "question") or "")
    game = ev_game or detect_game(ev.get("slug"), ev.get("title"), ev.get("tags"))
    if game == "other":
        game = detect_game(str(mget(m, "slug") or ""), q, None)
    closed = mget(m, "closed")
    return {
        "cid": cid,
        "mid": str(mget(m, "id") or ""),
        "event_id": str(ev.get("id") or ""),
        "slug": str(mget(m, "slug") or ""),
        "question": q[:240],
        "git": str(mget(m, "groupItemTitle") or "")[:80],
        "game": game,
        "kind": kind,
        "map_no": map_no,
        "bo": detect_bo(q, ev.get("title")),
        "smt": str(mget(m, "sportsMarketType") or "")[:40],
        "out0": outs[0] if len(outs) > 0 else "",
        "out1": outs[1] if len(outs) > 1 else "",
        "tok0": clob[0] if len(clob) > 0 else "",
        "tok1": clob[1] if len(clob) > 1 else "",
        "alt0": pos[0] if len(pos) > 0 else "",
        "alt1": pos[1] if len(pos) > 1 else "",
        "start_ts": start_ts(m, ev),
        "closed_ts": parse_ts(mget(m, "closedTime")) or None,
        "closed": 1 if closed in (True, "true", "True") else 0,
        "pay0": p0,
        "pay1": p1,
        "volume": float(vol),
        "delay": int(fnum(mget(m, "secondsDelay")) or 0),
        "fee_rate": rate,
        "fee_exp": expo,
    }
