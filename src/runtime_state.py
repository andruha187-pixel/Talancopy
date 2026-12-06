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


def _markets(raw: str) -> list:
    out = []
    for part in (raw or "").split(","):
        if ":" in part:
            c, t = (x.strip().lower() for x in part.split(":", 1))
            if c in ALL_COINS and t in TFS:
                out.append(f"{c}:{t}")
    return out


def _tfs(raw: str) -> list:
    return [t for t in (a.strip().lower() for a in (raw or "").split(",")) if t in TFS]


VARIANT_KEYS = "AFGHICEBD"
SCHEMA = 3                      # 2 — пауза после исполнения (06.12); 3 — быстрые варианты G/H/I (06.12, днём)


def _variants(raw: str) -> list:
    want = [x.strip().upper() for x in (raw or "").split(",")]
    return [v for v in VARIANT_KEYS if v in want]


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
        "fast_atr": float(settings.FAST_GUARD_ATR),
        "fast_window": float(settings.FAST_WINDOW_SEC),
        "fast_cool": float(settings.FAST_COOLDOWN_SEC),
        "imb_min": float(settings.IMB_MIN),
        "cool5": float(settings.MAKER5_COOLDOWN_SEC),
        "cool15": float(settings.MAKER15_COOLDOWN_SEC),
        "cross_fill": bool(settings.MAKER_CROSS_FILL),
        "live_on": bool(settings.LIVE_ON),
        "live_variant": (settings.LIVE_VARIANT or "H").strip().upper()[:1] or "H",
        "live_markets": _markets(settings.LIVE_MARKETS) or ["btc:5m"],
        "live_size": float(settings.LIVE_SIZE),
        "live_max_shares": float(settings.LIVE_MAX_SHARES),
        "live_max_usd": float(settings.LIVE_MAX_USD),
        "live_day_loss": float(settings.LIVE_DAY_LOSS),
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


def cooldown(tf: str) -> float:
    return float(get("cool15") if tf == "15m" else get("cool5"))


def migrate(now: float) -> str:
    """Обновление схемы. 1→2: исполнения первого теста (без паузы) — в отдельные варианты A1/B1/C1/D1, варианты и
    паузы — новые по умолчанию. 2→3: включить новые варианты (G, H, I), остальное не трогать.
    Возвращает текст для стартового сообщения ("" — ничего не менялось)."""
    cur = storage.get_setting("schema")
    if cur == SCHEMA:
        return ""
    c = storage.conn()
    if cur == 2:
        storage.set_setting("schema", SCHEMA)
        storage.set_setting("schema_since", now)
        reset_cache()
        set("variants", ["A", "F", "G", "H", "I"])      # явно — даже если в Coolify задан старый MAKER_VARIANTS
        return ("⚡ Обновление теста v4: добавлены быстрые варианты G (как A), H (как F) и I (как G, но не ставит "
                "сторону, когда продавцов на лучшей цене заметно больше) — снимают заявку стороны сразу после рывка "
                "Binance против неё. A и F остались как были — для сравнения. C и E выключены (история в 📊 сохранилась).")
    moved = c.execute("SELECT COUNT(*) FROM mk_fills WHERE variant IN ('A','B','C','D')").fetchone()[0]
    c.execute("UPDATE mk_fills SET variant = variant || '1' WHERE variant IN ('A','B','C','D')")
    storage.set_setting("schema", SCHEMA)
    storage.set_setting("schema_since", now)
    for k in ("variants", "cool5", "cool15", "cross_fill"):
        storage.set_setting("rt:" + k, None)
        c.execute("DELETE FROM bot_settings WHERE key=?", ("rt:" + k,))
    reset_cache()
    if not moved:
        return ""
    return ("🔄 Обновление теста: после исполнения на стороне — пауза (5m 30 с, 15m 60 с), «продавец в стакане» "
            "больше не считается исполнением. Результаты первого теста — в 📊 отдельно (A1–D1).")


def window(tf: str) -> tuple[int, int]:
    """(с какой секунды до конца, по какую) — котируем, пока from ≥ осталось ≥ to."""
    a, b = (get("w15_from"), get("w15_to")) if tf == "15m" else (get("w5_from"), get("w5_to"))
    return max(a, b), min(a, b)
