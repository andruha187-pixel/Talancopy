"""
Настройки, которые меняются кнопками в Telegram. Стартовые значения — из config
(переменные окружения); изменённые хранятся в базе (bot_settings, ключи «rt:…»)
и переживают перезапуск, если база на постоянном томе.
"""
from __future__ import annotations

from config import ALL_COINS, settings
from src import storage

TFS = ("5m", "15m")


def _coins(raw: str) -> list:
    return [c for c in (a.strip().lower() for a in (raw or "").split(",")) if c in ALL_COINS]


def _tfs(raw: str) -> list:
    return [t for t in (a.strip().lower() for a in (raw or "").split(",")) if t in TFS]


def _variants(raw: str) -> list:
    return [v for v in "ABCD" if v in [x.strip().upper() for x in (raw or "").split(",")]]


def defaults() -> dict:
    return {
        "on": bool(settings.MAKER_ON),
        "variants": _variants(settings.MAKER_VARIANTS) or ["A"],
        "coins": _coins(settings.MAKER_COINS) or ["btc"],
        "tfs": _tfs(settings.MAKER_TFS) or list(TFS),
        "size": float(settings.MAKER_SIZE),
        "min_price": float(settings.MAKER_MIN_PRICE),
        "max_price": float(settings.MAKER_MAX_PRICE),
        "improve": bool(settings.MAKER_IMPROVE),
        "max_shares": float(settings.MAKER_MAX_SHARES),
        "max_usd": float(settings.MAKER_MAX_USD),
        "w15_from": int(settings.MAKER15_FROM_SEC),
        "w15_to": int(settings.MAKER15_TO_SEC),
        "w5_from": int(settings.MAKER5_FROM_SEC),
        "w5_to": int(settings.MAKER5_TO_SEC),
        "guard_atr": float(settings.GUARD_MOVE_ATR),
        "guard_window": float(settings.GUARD_WINDOW_SEC),
        "guard_cooldown": float(settings.GUARD_COOLDOWN_SEC),
    }


_cache: dict | None = None


def _load() -> dict:
    global _cache
    if _cache is None:
        vals = defaults()
        for k in list(vals):
            v = storage.get_setting("rt:" + k)
            if v is not None:
                vals[k] = v
        _cache = vals
    return _cache


def reset_cache() -> None:
    global _cache
    _cache = None


def get(key: str):
    return _load()[key]


def all_values() -> dict:
    return dict(_load())


def set(key: str, value) -> None:  # noqa: A001 — как в боте 2
    vals = _load()
    if key not in vals:
        raise KeyError(key)
    base = defaults()[key]
    if isinstance(base, bool):
        value = bool(value)
    elif isinstance(base, int):
        value = int(value)
    elif isinstance(base, float):
        value = float(value)
    elif isinstance(base, list):
        value = list(value)
    vals[key] = value
    storage.set_setting("rt:" + key, value)


def window(tf: str) -> tuple[int, int]:
    """(с какой секунды до конца, по какую) — котируем, пока from ≥ осталось ≥ to."""
    a, b = (get("w15_from"), get("w15_to")) if tf == "15m" else (get("w5_from"), get("w5_to"))
    return max(a, b), min(a, b)
