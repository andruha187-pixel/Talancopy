"""
Конфигурация 🧪 мейкер-бота (тест без денег). Все настройки — из переменных
окружения (.env / Environment Variables в Coolify), ключи не хардкодим.

Почти всё ниже — стартовые значения: дальше монеты, рынки, размер заявки,
цены, окно котирования и защита меняются кнопками в Telegram (⚙️ Настройки)
и хранятся в базе (data/maker.db).
"""
import os
from dataclasses import dataclass, field
from dotenv import load_dotenv

load_dotenv()


def _get_bool(name: str, default: bool) -> bool:
    val = os.getenv(name)
    if val is None:
        return default
    return val.strip().lower() in ("1", "true", "yes", "on")


def _get_float(name: str, default: float) -> float:
    val = os.getenv(name)
    return float(val) if val else default


def _get_int(name: str, default: int) -> int:
    val = os.getenv(name)
    return int(val) if val else default


def _coins(raw: str) -> list:
    return [a.strip().lower() for a in (raw or "").split(",") if a.strip()]


ALL_COINS = ["btc", "eth", "sol", "xrp", "doge", "hype", "bnb"]


@dataclass
class Settings:
    # --- Монеты ---
    # ASSETS — по каким монетам держим потоки цен (Chainlink, ATR, Binance): все, чтобы монету можно было
    # включить кнопкой без перезапуска. MAKER_COINS — где котируем при старте (по умолчанию только BTC).
    ASSETS: list = field(default_factory=lambda: _coins(os.getenv("ASSETS", ",".join(ALL_COINS))))
    MAKER_COINS: str = os.getenv("MAKER_COINS", "btc")
    # Рынки: 5m и/или 15m
    MAKER_TFS: str = os.getenv("MAKER_TFS", "5m,15m")
    MAKER_ON: bool = _get_bool("MAKER_ON", True)
    # Какие варианты правила считать параллельно (у каждого свои воображаемые заявки и свой итог):
    # A — лучшая цена покупки, обе стороны; C — только фаворит; E — фаворит во второй части окна;
    # F — фаворит от 0.60; B (на тик ниже) и D (только аутсайдер) — были в первом тесте, оба в минусе
    MAKER_VARIANTS: str = os.getenv("MAKER_VARIANTS", "A,C,E,F")

    # --- Заявка ---
    # Акций в одной заявке (минимум биржи — 5). На каждую сторону (Up и Down) — одна заявка за раз.
    MAKER_SIZE: float = _get_float("MAKER_SIZE", 5.0)
    # Котируем, только если наша цена покупки в этих пределах
    MAKER_MIN_PRICE: float = _get_float("MAKER_MIN_PRICE", 0.10)
    MAKER_MAX_PRICE: float = _get_float("MAKER_MAX_PRICE", 0.95)
    # true — если между лучшей покупкой и продажей ≥ 2 тиков, ставим на тик лучше (первые в очереди)
    MAKER_IMPROVE: bool = _get_bool("MAKER_IMPROVE", True)
    # Лимиты на одно окно: акций на сторону и $ на обе стороны вместе
    MAKER_MAX_SHARES: float = _get_float("MAKER_MAX_SHARES", 40.0)
    MAKER_MAX_USD: float = _get_float("MAKER_MAX_USD", 30.0)
    # Когда котируем — секунд до конца окна: 15m с 15:00 до 4:00, 5m с 5:00 до 1:30 (как у кошелька 0x2a54…)
    MAKER15_FROM_SEC: int = _get_int("MAKER15_FROM_SEC", 900)
    MAKER15_TO_SEC: int = _get_int("MAKER15_TO_SEC", 240)
    MAKER5_FROM_SEC: int = _get_int("MAKER5_FROM_SEC", 300)
    MAKER5_TO_SEC: int = _get_int("MAKER5_TO_SEC", 90)
    # Переставлять заявку не чаще раза в N секунд; новая заявка «встаёт» через MAKER_LATENCY_SEC (задержка сети)
    MAKER_REQUOTE_SEC: float = _get_float("MAKER_REQUOTE_SEC", 1.0)
    # Пауза после исполнения на этой стороне, секунд: чтобы покупки шли по всему окну, а не упирались
    # в лимит в первую минуту (у кошелька 0x2a54… ~3 исполнения на рынок 5m)
    MAKER5_COOLDOWN_SEC: float = _get_float("MAKER5_COOLDOWN_SEC", 30.0)
    MAKER15_COOLDOWN_SEC: float = _get_float("MAKER15_COOLDOWN_SEC", 60.0)
    # «Продавец в стакане по нашей цене» считать исполнением? Если мы перебили цену, а продажа опустилась
    # до нашей — чаще это другой мейкер со «только мейкер» заявкой, и в жизни сделки не было бы. По умолчанию — нет.
    MAKER_CROSS_FILL: bool = _get_bool("MAKER_CROSS_FILL", False)
    MAKER_LATENCY_SEC: float = _get_float("MAKER_LATENCY_SEC", 0.3)
    MAKER_LOOP_SEC: float = _get_float("MAKER_LOOP_SEC", 0.25)

    # --- 🛡 Защита от рывков ---
    # Цена монеты (Binance, иначе Chainlink) за GUARD_WINDOW_SEC секунд прошла ≥ GUARD_MOVE_ATR × ATR(1m) —
    # снимаем все заявки по монете на GUARD_COOLDOWN_SEC секунд. 0 — выключено.
    GUARD_MOVE_ATR: float = _get_float("GUARD_MOVE_ATR", 0.5)
    GUARD_WINDOW_SEC: float = _get_float("GUARD_WINDOW_SEC", 3.0)
    GUARD_COOLDOWN_SEC: float = _get_float("GUARD_COOLDOWN_SEC", 5.0)
    BINANCE_WS_URL: str = os.getenv("BINANCE_WS_URL", "wss://stream.binance.com:9443/stream")

    # --- ATR: Wilder по 1-минутным свечам Binance (как в боте 2) ---
    ATR_PERIOD: int = _get_int("ATR_PERIOD", 7)
    ATR_REFRESH_SEC: float = _get_float("ATR_REFRESH_SEC", 10.0)
    BINANCE_BASE_URL: str = os.getenv("BINANCE_BASE_URL", "https://api.binance.com")
    BINANCE_FUTURES_URL: str = os.getenv("BINANCE_FUTURES_URL", "https://fapi.binance.com")

    # --- Цена Chainlink (по ней Polymarket решает исход): страйк, текущая цена, исход окна ---
    CHAINLINK_MAX_AGE_SEC: float = _get_float("CHAINLINK_MAX_AGE_SEC", 5.0)
    CHAINLINK_USE_POLYBOLT: bool = _get_bool("CHAINLINK_USE_POLYBOLT", True)
    CHAINLINK_POLYBOLT_URL: str = os.getenv("CHAINLINK_POLYBOLT_URL", "wss://ws-live-v2.polymarket.com/ws")
    CHAINLINK_USE_RTDS: bool = _get_bool("CHAINLINK_USE_RTDS", True)
    CHAINLINK_RTDS_URL: str = os.getenv("CHAINLINK_RTDS_URL", "wss://ws-live-data.polymarket.com")
    POLY_API_KEY: str = os.getenv("POLY_API_KEY", "")
    POLY_API_SECRET: str = os.getenv("POLY_API_SECRET", "")
    POLY_API_PASSPHRASE: str = os.getenv("POLY_API_PASSPHRASE", "")

    # --- Polymarket ---
    POLY_HOST: str = os.getenv("POLY_HOST", "https://clob.polymarket.com")
    GAMMA_HOST: str = os.getenv("GAMMA_HOST", "https://gamma-api.polymarket.com")
    POLY_CHAIN_ID: int = _get_int("POLY_CHAIN_ID", 137)
    # Ключ нужен только для потока цен Chainlink (PolyBolt): бот лишь читает по нему API-ключи. Ордеров нет.
    POLY_PRIVATE_KEY: str = os.getenv("POLY_PRIVATE_KEY", "")
    POLY_FUNDER_ADDRESS: str = os.getenv("POLY_FUNDER_ADDRESS", "")

    # --- Путь окна для анализа: точка каждые REC_STEP_SEC секунд ---
    REC_STEP_SEC: float = _get_float("REC_STEP_SEC", 3.0)

    # --- Telegram ---
    TELEGRAM_BOT_TOKEN: str = os.getenv("TELEGRAM_BOT_TOKEN", "")
    TELEGRAM_CHAT_ID: str = os.getenv("TELEGRAM_CHAT_ID", "")

    # --- База и отчёт ---
    DB_PATH: str = os.getenv("DB_PATH", "data/maker.db")
    REPORTS_DIR: str = os.getenv("REPORTS_DIR", "data/reports")
    # Итог за сутки — сообщением в REPORT_HOUR:05 по REPORT_TZ (-1 — не присылать)
    REPORT_HOUR: int = _get_int("REPORT_HOUR", 0)
    REPORT_TZ: str = os.getenv("REPORT_TZ", "Europe/Tallinn")
    # Сколько дней хранить путь окон и журнал снятий защитой (исполнения и итоги окон — всегда)
    KEEP_DAYS: int = _get_int("KEEP_DAYS", 14)


settings = Settings()
