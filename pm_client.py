"""
Клиент Polymarket (официальный SDK polymarket-client, импорт `polymarket`) для 💰 реальных заявок.

Создаётся лениво и только когда включены реальные заявки. Тип кошелька (EOA / прокси / Safe /
deposit wallet) SDK определяет сам, как в боте 2. Для тестов клиента можно подменить: set_client().
"""
from __future__ import annotations
import inspect
import math

from config import settings

_client = None


def set_client(client) -> None:
    """Подменить клиента (тесты) или сбросить (None)."""
    global _client
    _client = client


async def get_client():
    global _client
    if _client is not None:
        return _client
    if not settings.POLY_PRIVATE_KEY:
        raise RuntimeError("нет POLY_PRIVATE_KEY — реальные заявки невозможны")
    from polymarket import AsyncSecureClient
    kwargs = dict(private_key=settings.POLY_PRIVATE_KEY)
    if settings.POLY_FUNDER_ADDRESS:
        kwargs["wallet"] = settings.POLY_FUNDER_ADDRESS
    _client = await AsyncSecureClient.create(**kwargs)
    return _client


def field(obj, key, default=None):
    if obj is None:
        return default
    if isinstance(obj, dict):
        return obj.get(key, default)
    return getattr(obj, key, default)


def parse_usdc_balance(resp) -> float | None:
    """USDC из ответа SDK о балансе: целое без точки ≥ 10000 — микро-USDC (как в CLOB), иначе доллары."""
    if resp is None:
        return None
    raw = resp if isinstance(resp, (int, float, str)) else None
    if raw is None:
        for key in ("balance", "collateral", "available", "amount", "usdc"):
            raw = field(resp, key)
            if raw is not None:
                break
    if raw is None or isinstance(raw, bool):
        return None
    try:
        if isinstance(raw, str):
            txt = raw.strip()
            val = float(txt)
            is_int = "." not in txt and "e" not in txt.lower()
        else:
            val = float(raw)
            is_int = isinstance(raw, int)
    except (TypeError, ValueError):
        return None
    if val < 0 or math.isnan(val):
        return None
    if is_int and val >= 10_000:
        val /= 1_000_000
    return round(val, 2)


async def get_usdc_balance() -> float | None:
    client = await get_client()
    calls = (("get_balance_allowance", {"asset_type": "COLLATERAL"}), ("get_balance_allowance", {}),
             ("get_collateral_balance", {}), ("get_balance", {}))
    for name, kwargs in calls:
        fn = getattr(client, name, None)
        if fn is None:
            continue
        try:
            res = fn(**kwargs)
            if inspect.isawaitable(res):
                res = await res
        except TypeError:
            continue
        val = parse_usdc_balance(res)
        if val is not None:
            return val
    return None
