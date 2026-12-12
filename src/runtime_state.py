"""Настройки, которые меняются кнопками в Telegram (хранятся в базе, переживают перезапуск)."""
from __future__ import annotations

from config import settings
from src import storage

_DEFAULTS = {
    "band_lo": settings.BAND_LO,
    "band_hi": settings.BAND_HI,
    "confirm_sec": settings.CONFIRM_SEC,
    "stake": settings.STAKE_USD,
    "paper_on": settings.PAPER_ON,
    "paper_notify": settings.PAPER_NOTIFY,
    "kinds": "match,map",
    "games": "all",
}
_state: dict = dict(_DEFAULTS)


def init_from_db() -> None:
    saved = storage.kv_get("runtime", {}) or {}
    _state.clear()
    _state.update(_DEFAULTS)
    for k, v in saved.items():
        if k in _DEFAULTS:
            _state[k] = v


def get(k: str):
    return _state.get(k, _DEFAULTS.get(k))


def set(k: str, v) -> None:  # noqa: A001 — как в остальных ботах
    _state[k] = v
    storage.kv_set("runtime", {kk: vv for kk, vv in _state.items() if kk in _DEFAULTS})


def kinds() -> tuple:
    return tuple(x for x in str(get("kinds") or "match,map").split(",") if x)


def games_ok(game: str) -> bool:
    g = str(get("games") or "all")
    return g == "all" or game in g.split(",")
