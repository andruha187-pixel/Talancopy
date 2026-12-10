"""
Обёртка над polymarket-client — официальным "унифицированным" Python SDK
Polymarket (import как `polymarket`).

История пакетов для этого проекта (все — реальные ошибки, с которыми
столкнулись на практике, не гипотетические):
  py-clob-client (v1)     -> архивирован, шлёт заведомо отклоняемые ордера
  py-clob-client-v2       -> сам Polymarket в официальном migration guide
                              велит с него уходить; плюс открытые баги с
                              "maker address not allowed" для части кошельков
  polymarket-client       -> актуальный официальный SDK, САМ определяет тип
                              кошелька (EOA/прокси/deposit wallet) вместо
                              того, чтобы просить вручную угадывать
                              signature_type — это как раз обходит класс
                              багов из py-clob-client-v2. Асинхронный.

Инициализация клиента ленивая — если PRIVATE_KEY не задан (например, ты
сначала хочешь погонять бота в DRY_RUN на паблик-данных), модуль всё
равно позволяет читать orderbook без авторизации через AsyncPublicClient.

ВАЖНО: SDK находится в статусе beta (это подтверждено самой документацией
Polymarket) — если после обновления вылезет что-то новое в духе смены
формата ответа, это ожидаемо для этой стадии проекта, не признак ошибки
в самом боте. Перед LIVE обязательно прогони scripts/test_live_order.py.
"""
from __future__ import annotations
import functools
import inspect
import math
from dataclasses import dataclass
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal, InvalidOperation

from config import settings
from src import book_stream

_client = None


@dataclass
class OrderBookSnapshot:
    best_bid: float | None
    best_ask: float | None
    ask_liquidity_usdc: float  # сумма price*size по верхним уровням asks
    tick_size: float = 0.01
    source: str = "rest"       # "ws" (живой стакан) или "rest" (фолбэк)
    # Уровни asks [(цена, размер), ...] по возрастанию цены — только у REST-
    # снимка (у WS их берём из book_stream). Нужны для fillable_usdc.
    asks: list | None = None


async def _get_client():
    global _client
    if _client is not None:
        return _client

    if not settings.POLY_PRIVATE_KEY:
        # Read-only режим — публичные эндпоинты без авторизации
        from polymarket import AsyncPublicClient
        _client = AsyncPublicClient()
        return _client

    from polymarket import AsyncSecureClient

    kwargs = dict(private_key=settings.POLY_PRIVATE_KEY)
    if settings.POLY_FUNDER_ADDRESS:
        # В этом SDK параметр называется `wallet`, не `funder` (как в
        # py-clob-client-v2) — это адрес аккаунта, которым торгуешь, если
        # он отличается от адреса, выведенного из приватного ключа.
        kwargs["wallet"] = settings.POLY_FUNDER_ADDRESS

    # Сознательно НЕ передаём signature_type — SDK определяет тип кошелька
    # сам (виден в client.wallet_type после создания).
    _client = await AsyncSecureClient.create(**kwargs)
    return _client


def _field(obj, key):
    """Достаём поле независимо от того, dict это или объект с атрибутами —
    разные версии/эндпоинты SDK отдают то так, то так."""
    if obj is None:
        return None
    if isinstance(obj, dict):
        return obj.get(key)
    return getattr(obj, key, None)


# Публичный алиас — late_bot.py читает поля ответа ордера тем же способом,
# не дублируя логику dict-vs-объект у себя.
response_field = _field


def _to_level(lvl) -> tuple[float, float] | None:
    price = _field(lvl, "price")
    size = _field(lvl, "size")
    try:
        return float(price), float(size)
    except (TypeError, ValueError):
        return None


async def get_orderbook(token_id: str, depth_levels: int = 5) -> OrderBookSnapshot:
    """REST-фолбэк (публичный эндпоинт). Используется, только если живой
    WS-стакан ещё не прогрелся или устарел — см. get_orderbook_cached."""
    client = await _get_client()
    book = await client.get_order_book(token_id=token_id)

    raw_asks = _field(book, "asks") or []
    raw_bids = _field(book, "bids") or []

    asks = sorted((lv for lv in (_to_level(l) for l in raw_asks) if lv), key=lambda x: x[0])
    bids = sorted((lv for lv in (_to_level(l) for l in raw_bids) if lv), key=lambda x: x[0], reverse=True)

    best_ask = asks[0][0] if asks else None
    best_bid = bids[0][0] if bids else None

    ask_liquidity = sum(price * size for price, size in asks[:depth_levels])
    tick_raw = _field(book, "tick_size") or _field(book, "tickSize")
    tick = float(tick_raw) if tick_raw else 0.01

    return OrderBookSnapshot(best_bid=best_bid, best_ask=best_ask, ask_liquidity_usdc=ask_liquidity,
                              tick_size=tick, source="rest", asks=asks)


def ws_snapshot(token_id: str, depth_levels: int = 5,
                max_age_ms: int = book_stream.MAX_BOOK_AGE_MS) -> OrderBookSnapshot | None:
    """Стакан только из живого WS-кэша, без запроса. None — если по токену
    нет свежего стакана или в нём нет asks. В REST отсюда не ходим никогда."""
    if not book_stream.is_fresh(token_id, max_age_ms):
        return None
    best_ask = book_stream.best_ask(token_id)
    if best_ask is None:
        return None
    return OrderBookSnapshot(best_bid=book_stream.best_bid(token_id), best_ask=best_ask,
                             ask_liquidity_usdc=book_stream.ask_liquidity_usdc(token_id, depth_levels),
                             tick_size=book_stream.tick_size(token_id), source="ws")


async def get_orderbook_cached(token_id: str, depth_levels: int = 5) -> OrderBookSnapshot:
    """
    Стакан "из прогрева": сначала смотрим в живой WS-кэш (book_stream) — там
    цена обновляется пушем с сервера без дополнительного сетевого раунд-трипа
    в момент принятия решения. Если кэш пуст или протух — падаем в REST.
    """
    snap = ws_snapshot(token_id, depth_levels)
    if snap is not None:
        return snap
    return await get_orderbook(token_id, depth_levels)


def fillable_usdc(token_id: str, max_price: float, book: OrderBookSnapshot) -> float:
    """Сколько USDC реально можно купить FOK-ордером с потолком max_price:
    сумма price*size по уровням asks не дороже потолка. Берём уровни из того
    же снимка, что уже получен (REST) или из живого WS-стакана — без лишнего
    запроса в момент входа."""
    if book.asks is not None:
        return sum(price * size for price, size in book.asks if price <= max_price + 1e-9)
    if book.source == "ws":
        return book_stream.ask_liquidity_upto(token_id, max_price)
    return book.ask_liquidity_usdc


def round_price_for_buy(price: float, tick_size: float) -> float:
    """
    Выравниваем цену BUY по шагу тика ВНИЗ (никогда не платим больше, чем
    планировали). Используется как верхний предел (worst-price) для
    market-ордера — защита от слиппеджа.
    """
    if tick_size <= 0:
        return round(price, 2)
    steps = math.floor(price / tick_size + 1e-9)
    return round(steps * tick_size, 6)


# ------------------------------------------------- точность сумм ордера ----
#
# Биржа принимает market-ордер BUY, только если сумма в USDC — не больше 2 знаков после запятой, а
# количество акций (сумма / цена) — не больше 4. Акции считает SDK: при шаге цены рынка 0.01 он
# округляет их до 4 знаков (биржа берёт), а при шаге 0.001 (Polymarket включает его, когда цена выше 0.96
# или ниже 0.04) — до 5, и тогда биржа отвечает «invalid amounts, the market buy orders maker amount
# supports a max accuracy of 2 decimals, taker amount a max of 4 decimals». Поэтому сумму перед отправкой
# чуть уменьшаем (на центы), чтобы у SDK акции вышли не длиннее 4 знаков при любом шаге цены.

MIN_ORDER_SHARES = 5.0         # меньше 5 акций биржа ордер не берёт — ниже этого сумму не режем
SHARE_DECIMALS = 4             # столько знаков у акций принимает биржа
_FINE_TICK_DECIMALS = 5        # столько знаков у акций оставляет SDK при шаге цены 0.001 / 0.005
MAX_TRIM_CENTS = 100           # сумму режем не больше чем на $1 (обычно — на несколько центов)
_AMOUNT_ERROR_MARKERS = ("invalid amount", "max accuracy")


def _places(value: Decimal) -> int:
    exp = value.normalize().as_tuple().exponent
    return 0 if isinstance(exp, str) else max(0, -exp)


def _quantize(value: Decimal, places: int, rounding: str) -> Decimal:
    if _places(value) <= places:
        return value
    return value.quantize(Decimal(10) ** -places, rounding=rounding)


@functools.lru_cache(maxsize=1)
def _sdk_rounds_shares_up() -> bool:
    """SDK до 0.11 округлял акции market-BUY с потолком цены вверх, с 0.11 — вниз (так сейчас)."""
    try:
        from importlib.metadata import version
        major, minor = (int("".join(ch for ch in part if ch.isdigit()) or 0)
                        for part in version("polymarket-client").split(".")[:2])
        return (major, minor) < (0, 11)
    except Exception:  # noqa: BLE001 — SDK не установлен или версия странная: считаем, что новый
        return False


def sdk_buy_shares(usdc: Decimal, price: Decimal, places: int, round_up: bool = False) -> Decimal:
    """Акции market-ордера BUY на сумму usdc по цене price — так, как их считает SDK, когда оставляет
    places знаков (повторяет его округление: сначала вверх до places+4 знаков, потом до places)."""
    raw = usdc / price
    if _places(raw) > places:
        raw = _quantize(raw, places + 4, ROUND_CEILING)
        if _places(raw) > places:
            raw = _quantize(raw, places, ROUND_CEILING if round_up else ROUND_FLOOR)
    return raw


def buy_amount(amount_usdc: float, price: float, *, exact: bool = False,
               min_shares: float = MIN_ORDER_SHARES) -> float | None:
    """Наибольшая сумма в центах — не больше amount_usdc и не меньше чем на min_shares акций, — при которой
    у market-ордера BUY по цене price акции выйдут не длиннее 4 знаков:
      exact=False — после округления SDK при любом шаге цены рынка (0.01 или 0.001);
      exact=True  — сумма / цена делится ровно, без всякого округления (подходит при любой версии SDK).
    None — если такой суммы нет в пределах MAX_TRIM_CENTS."""
    try:
        p = Decimal(str(price))
        cents = int((Decimal(str(amount_usdc)) * 100).to_integral_value(rounding=ROUND_FLOOR))
    except (InvalidOperation, ValueError, TypeError):
        return None
    if p <= 0 or cents <= 0:
        return None
    floor_shares = Decimal(str(min_shares or 0))
    round_up = _sdk_rounds_shares_up()
    for c in range(cents, max(cents - MAX_TRIM_CENTS, 1) - 1, -1):
        usdc = Decimal(c) / 100
        if usdc / p < floor_shares:
            break
        shares = usdc / p if exact else sdk_buy_shares(usdc, p, _FINE_TICK_DECIMALS, round_up)
        if _places(shares) <= SHARE_DECIMALS:
            return float(usdc)
    return None


def exact_buy(amount_usdc: float, price_cap: float) -> tuple[float, float] | None:
    """Запасной вариант, если биржа всё же отклонила суммы: (потолок цены, сумма), при которых сумма / цена
    делится ровно. Сначала по тому же потолку, потом по потолку, округлённому вниз до 0.01 (при цене с 2
    знаками такая сумма всегда находится в пределах $1). None — не нашлось."""
    caps = [round(price_cap, 6)]
    cap2 = math.floor(price_cap * 100 + 1e-9) / 100
    if 0 < cap2 < price_cap - 1e-9:
        caps.append(round(cap2, 2))
    for cap in caps:
        amount = buy_amount(amount_usdc, cap, exact=True)
        if amount is not None:
            return cap, amount
    return None


def is_amount_error(exc: BaseException) -> bool:
    """Биржа отклонила ордер из-за точности сумм («invalid amounts … max accuracy …»)."""
    text = _text(exc)
    return any(marker in text for marker in _AMOUNT_ERROR_MARKERS)


async def _market_buy(client, token_id: str, price_cap: float, amount_usdc: float, order_type: str):
    return await client.place_market_order(
        token_id=token_id,
        side="BUY",
        amount=f"{amount_usdc:.2f}",
        max_price=str(round(price_cap, 6)),
        order_type=order_type,
    )


async def place_buy_order(token_id: str, price_cap: float, amount_usdc: float, tick_size: float = 0.01,
                          order_type: str = "FOK") -> dict:
    """
    Market-ордер BUY. amount_usdc — ДОЛЛАРОВАЯ сумма к трате (для BUY
    market-ордеров в этом SDK amount — USD-номинал до комиссии, а не
    количество акций). max_price — худшая допустимая цена исполнения:
    с ним SDK ставит ордер ровно по этой цене и не запрашивает стакан.

    Сумму перед отправкой режем на центы под точность биржи (см. buy_amount). Если биржа всё равно
    ответила «invalid amounts» — сразу один повтор с суммой, которая делится на цену ровно (exact_buy).

    order_type:
      "FOK" — всё или ничего;
      "FAK" — исполнить сколько есть по цене не хуже потолка, остаток
              отменить (так входит ⏱ бот — см. late_bot._live_buy).
    """
    client = await _get_client()
    amount = buy_amount(amount_usdc, price_cap)
    if amount is None:
        amount = round(amount_usdc, 2)
    try:
        return await _market_buy(client, token_id, price_cap, amount, order_type)
    except Exception as exc:  # noqa: BLE001
        if not is_amount_error(exc):
            raise
        retry = exact_buy(amount_usdc, price_cap)
        if retry is None or (abs(retry[0] - price_cap) < 1e-9 and abs(retry[1] - amount) < 1e-9):
            raise
        cap2, amount2 = retry
        return await _market_buy(client, token_id, cap2, amount2, order_type)


def filled_amounts(resp) -> tuple[float, float] | None:
    """(USDC потрачено, акций получено) из ответа на BUY-ордер: makingAmount /
    takingAmount (в SDK — making_amount / taking_amount). None — если сумм в
    ответе нет или они не числа."""
    making = _field(resp, "making_amount")
    if making is None:
        making = _field(resp, "makingAmount")
    taking = _field(resp, "taking_amount")
    if taking is None:
        taking = _field(resp, "takingAmount")
    try:
        return float(making), float(taking)
    except (TypeError, ValueError):
        return None


_NO_FILL_MARKERS = ("fully filled", "no orders found", "no match", "insufficientliquidity",
                    "insufficient liquidity", "couldn't be", "could not be", "fok order", "fak order")
# Ошибки, которые повтором не лечатся: денег/разрешения нет, ключ или подпись неверны, доступ закрыт
_FATAL_MARKERS = ("not enough balance", "insufficient balance", "insufficient funds", "balance is not enough",
                  "allowance", "invalid signature", "signature", "unauthorized", "invalid api key", "api key",
                  "forbidden", "401", "403", "geoblock", "restricted", "banned", "invalid private key",
                  "maker address not allowed")


def _text(exc: BaseException) -> str:
    return f"{type(exc).__name__}: {exc}".lower()


def is_no_fill_error(exc: BaseException) -> bool:
    """Ордер отклонён, потому что по нашей цене в стакане уже нечего купить
    (цена ушла, заявки сняли) — такое имеет смысл повторить по свежему
    стакану. Ошибки баланса, подписи и т.п. повторять бессмысленно."""
    text = _text(exc)
    return any(marker in text for marker in _NO_FILL_MARKERS)


def is_fatal_error(exc: BaseException) -> bool:
    """Ошибка, после которой в этом окне пробовать снова бессмысленно (баланс, разрешения, ключ)."""
    text = _text(exc)
    return not is_no_fill_error(exc) and any(marker in text for marker in _FATAL_MARKERS)


# --------------------------------------------------------------- баланс ----

def parse_usdc_balance(resp) -> float | None:
    """USDC из ответа SDK о балансе. Поле balance (или collateral / available / amount); целое число
    без точки — в микро-USDC (6 знаков, как в CLOB: «213400000» = $213.40), с точкой — уже в долларах."""
    if resp is None:
        return None
    if isinstance(resp, (int, float, str)):
        raw = resp
    else:
        raw = None
        for key in ("balance", "collateral", "available", "amount", "usdc"):
            raw = _field(resp, key)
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
        val /= 1_000_000                       # микро-USDC
    return round(val, 2)


async def get_usdc_balance() -> float | None:
    """Свободные USDC на торговом кошельке (по SDK). None — без ключа или если SDK баланс не отдал."""
    if not settings.POLY_PRIVATE_KEY:
        return None
    client = await _get_client()
    calls = (("get_balance_allowance", {"asset_type": "COLLATERAL"}), ("get_balance_allowance", {}),
             ("get_collateral_balance", {}), ("get_balance", {}))
    last_exc = None
    for name, kwargs in calls:
        fn = getattr(client, name, None)
        if fn is None:
            continue
        try:
            res = fn(**kwargs)
            if inspect.isawaitable(res):
                res = await res
        except TypeError as exc:              # другая сигнатура — пробуем следующий вариант
            last_exc = exc
            continue
        val = parse_usdc_balance(res)
        if val is not None:
            return val
    if last_exc is not None:
        raise last_exc
    return None


_warmed_tokens: set[str] = set()


async def prewarm_market(token_ids: list[str]) -> int:
    """Прогрев рынка в SDK для токенов нового окна. Перед первым ордером по
    токену SDK запрашивает метаданные рынка (шаг цены, тип рынка, комиссию) —
    лишний сетевой запрос ровно в момент сигнала, а рынок 5m новый каждые
    5 минут. create_market_order подписывает ордер локально и НЕ отправляет
    его, но по пути кладёт метаданные в кэш SDK. Ошибки игнорируем: прогрев
    необязателен."""
    if not settings.POLY_PRIVATE_KEY:
        return 0
    try:
        client = await _get_client()
    except Exception:  # noqa: BLE001
        return 0
    create = getattr(client, "create_market_order", None)
    if create is None:
        return 0
    if len(_warmed_tokens) > 5000:
        _warmed_tokens.clear()
    warmed = 0
    for token_id in token_ids:
        if not token_id or token_id in _warmed_tokens:
            continue
        _warmed_tokens.add(token_id)
        try:
            res = create(token_id=token_id, side="BUY", amount="5", max_price="0.5", order_type="FAK")
            if inspect.isawaitable(res):
                await res
            warmed += 1
        except Exception:  # noqa: BLE001
            pass
    return warmed
