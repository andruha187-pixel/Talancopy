"""Мелкие помощники: разбор времени и списков из API, формат чисел и времени для сообщений."""
from __future__ import annotations
import json
import re
import time
from datetime import datetime, timezone

MSK_SHIFT = 3 * 3600          # сообщения пишем по Москве (как в остальных ботах), в базе — UTC


def now() -> float:
    return time.time()


def parse_ts(x) -> int | None:
    """Время из API в секунды UTC. Понимает ISO ('2026-07-20T14:00:00Z', '2026-07-20 14:00:00+00'),
    числа в секундах и миллисекундах. Пусто/мусор → None."""
    if x is None or x == "":
        return None
    if isinstance(x, (int, float)):
        v = float(x)
        if v <= 0:
            return None
        return int(v / 1000) if v > 1e11 else int(v)
    s = str(x).strip()
    if not s:
        return None
    if re.fullmatch(r"\d+(\.\d+)?", s):
        return parse_ts(float(s))
    s2 = s.replace("Z", "+00:00")
    s2 = re.sub(r"([+-]\d{2})$", r"\1:00", s2)          # '+00' → '+00:00'
    s2 = re.sub(r"(\.\d{6})\d+", r"\1", s2)             # наносекунды → микро
    try:
        d = datetime.fromisoformat(s2)
    except ValueError:
        return None
    if d.tzinfo is None:
        d = d.replace(tzinfo=timezone.utc)
    return int(d.timestamp())


def parse_list(x) -> list:
    """Поле API бывает списком или JSON-строкой ('["A","B"]'). Возвращаем список (или [])."""
    if x is None:
        return []
    if isinstance(x, list):
        return x
    if isinstance(x, str):
        s = x.strip()
        if not s:
            return []
        try:
            v = json.loads(s)
        except ValueError:
            return [p.strip() for p in s.split(",") if p.strip()]
        return v if isinstance(v, list) else []
    return []


def fnum(x) -> float | None:
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if v == v else None          # NaN → None


def iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def msk(ts: float | None, fmt: str = "%d.%m %H:%M") -> str:
    if not ts:
        return "—"
    return datetime.fromtimestamp(ts + MSK_SHIFT, timezone.utc).strftime(fmt)


def money(x: float) -> str:
    sign = "+" if x > 0 else ("−" if x < 0 else "")
    return f"{sign}${abs(x):,.0f}" if abs(x) >= 100 else f"{sign}${abs(x):.2f}"


def pct(x: float | None, digits: int = 1) -> str:
    if x is None:
        return "—"
    return f"{x * 100:.{digits}f}%"


def spct(x: float | None, digits: int = 1) -> str:
    """Знаковый процент (для EV): +1.2% / −0.8%."""
    if x is None:
        return "—"
    v = x * 100
    sign = "+" if v > 0.0 else ("−" if v < 0.0 else "")
    return f"{sign}{abs(v):.{digits}f}%"


def esc(s) -> str:
    """Экранирование для parse_mode=HTML."""
    return str(s).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
