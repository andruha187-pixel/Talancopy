"""
Конфигурация бота. Все настройки — из переменных окружения (.env), см.
.env.example. Ключи не хардкодим.

Бот один: ⏱ поздний вход на 5-минутных рынках Up/Down Polymarket — за ~3 минуты
до конца окна покупаем сторону, которая уже далеко ушла от страйка (src/late_bot.py).
Почти всё ниже — только стартовые значения: дальше настройки меняются кнопками в
Telegram и хранятся в базе.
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


@dataclass
class Settings:
    # --- Монеты ---
    # ASSETS — какие 5m-рынки бот пишет (все, даже выключенные — для подбора по архивам).
    # LATE_COINS — по каким ставит стратегия при старте (✅); LATE_LIVE_COINS — какие
    # сразу 🔴 (реальные ставки, когда бот в 🔴 LIVE; по умолчанию ни одной).
    # По умолчанию ✅ — BTC, ETH, SOL, XRP, DOGE, BNB (у каждой свои пороги по архиву
    # 21.10–13.11 — см. LATE_COIN_PRESET), HYPE — давно нет данных.
    ASSETS: list = field(default_factory=lambda: _coins(os.getenv("ASSETS", "btc,eth,sol,xrp,bnb,doge,hype")))
    LATE_COINS: str = os.getenv("LATE_COINS", "btc,eth,sol,xrp,doge,bnb")
    LATE_LIVE_COINS: str = os.getenv("LATE_LIVE_COINS", "")

    # --- Режим ---
    # true — ни одного реального ордера (общий выключатель, 🔴 Включить LIVE в меню)
    DRY_RUN: bool = _get_bool("DRY_RUN", True)

    # --- ⏱ Правило входа (всё — кнопками в ⚙️ Настройках) ---
    LATE_ENABLED: bool = _get_bool("LATE_ENABLED", True)
    # Окно входа — секунд до конца окна: с LATE_FROM_SEC до LATE_TO_SEC (3:30 → 3:20)
    LATE_FROM_SEC: int = _get_int("LATE_FROM_SEC", 210)
    LATE_TO_SEC: int = _get_int("LATE_TO_SEC", 200)
    # Цена стороны-лидера (ask)
    LATE_MIN_PRICE: float = _get_float("LATE_MIN_PRICE", 0.96)
    LATE_MAX_PRICE: float = _get_float("LATE_MAX_PRICE", 0.97)
    # Цена Chainlink ушла от страйка не меньше чем на столько процентов…
    LATE_MIN_DIST_PCT: float = _get_float("LATE_MIN_DIST_PCT", 0.10)
    # …и не меньше чем на столько ATR (0 — без условия по ATR)
    LATE_MIN_ATR: float = _get_float("LATE_MIN_ATR", 2.0)
    # Сумма входа, USDC (но не меньше 5 акций — меньший ордер биржа не берёт)
    LATE_STAKE_USDC: float = _get_float("LATE_STAKE_USDC", 5.0)
    # Дневной стоп реальных ставок, USDC (UTC-сутки; 0 — без стопа)
    LATE_STOP_USDC: float = _get_float("LATE_STOP_USDC", 30.0)
    # 🌪 Резкий рынок — не ставить (0 — фильтр выключен): если ATR сейчас ≥ LATE_HOT_ATR_X × ATR 15 минут назад
    # (волатильность резко выросла) или цена за 10 минут уже ушла в сторону ставки на ≥ LATE_HOT_MOVE_PCT %.
    # По архиву BTC 18.09–25.11, окно 4:30–3:20: 1.7 и 0.45 — 278 ставок и 1 проигрыш вместо 385 и 6.
    # Кнопками — в ⚙️ Настройках (🌪).
    LATE_HOT_ATR_X: float = _get_float("LATE_HOT_ATR_X", 0.0)
    LATE_HOT_MOVE_PCT: float = _get_float("LATE_HOT_MOVE_PCT", 0.0)
    # Свои пороги монет по умолчанию (по архиву 21.10–13.11, вход 3:30–3:20 по 0.96–0.97): BTC ⬇️ DOWN ≥0.15%,
    # SOL ≥2.5 ATR, XRP ≥0.12%, DOGE и BNB — реальные только UP. Ставятся один раз (и в уже работающей базе —
    # только тем монетам, у которых своё ещё не задано); дальше меняются кнопками. false — не ставить.
    LATE_COIN_PRESET: bool = _get_bool("LATE_COIN_PRESET", True)
    # Банк для ставок «% от банка» (у монеты в 🪙), если баланс кошелька прочитать нельзя
    # (нет ключа или SDK не отдаёт баланс). 0 — не задан: тогда такие монеты ставят общую сумму.
    LATE_BANK_USDC: float = _get_float("LATE_BANK_USDC", 0.0)

    # --- ➕ Докупка на откате (всё — кнопками в ➕ Докупке) ---
    # После основной ставки цена нашей стороны опустилась до уровня — докупка по нему (каждый уровень —
    # раз за окно). Тестовая (по стакану) — всегда, пока докупка включена.
    LATE_ADDON_ON: bool = _get_bool("LATE_ADDON_ON", True)
    # true — ещё и реальные ордера (если по окну есть реальная основная ставка); false — только тест
    LATE_ADDON_LIVE: bool = _get_bool("LATE_ADDON_LIVE", False)
    LATE_ADDON_LEVELS: str = os.getenv("LATE_ADDON_LEVELS", "0.95,0.94,0.93,0.92,0.91,0.90")
    # Сумма на уровень, USDC (реальная — не меньше 5 акций: меньший ордер биржа не берёт)
    LATE_ADDON_USDC: float = _get_float("LATE_ADDON_USDC", 1.0)
    # > 0 — на уровень не $, а столько % от банка (свой банк монеты 🏦, а нет его — общий; банк
    # неизвестен — LATE_ADDON_USDC). 0 — фиксированная сумма.
    LATE_ADDON_PCT: float = _get_float("LATE_ADDON_PCT", 0.0)

    # --- ⏱15 15-минутные рынки: запись окон, тестовые и (по кнопке) реальные ставки с докупкой ---
    # Окна 15m пишутся по всем ASSETS (архив для подбора правила). Вкл/выкл — кнопкой ⏱ 15m.
    LATE15_ON: bool = _get_bool("LATE15_ON", True)
    # По каким монетам ставить 15m (тест и реальные). Правило подобрано по BTC — по умолчанию только он.
    LATE15_COINS: str = os.getenv("LATE15_COINS", "btc")
    # Правило 15m по архиву 18.09–22.11: за 8:30–8:00 до конца сторона по цене 0.96–0.97, ≥0.10% и ≥2 ATR
    # (окно и сумма — ещё и кнопками в ⏱ 15m; цена и пороги — только здесь)
    LATE15_FROM_SEC: int = _get_int("LATE15_FROM_SEC", 510)
    LATE15_TO_SEC: int = _get_int("LATE15_TO_SEC", 480)
    LATE15_MIN_PRICE: float = _get_float("LATE15_MIN_PRICE", 0.96)
    LATE15_MAX_PRICE: float = _get_float("LATE15_MAX_PRICE", 0.97)
    LATE15_MIN_DIST_PCT: float = _get_float("LATE15_MIN_DIST_PCT", 0.10)
    LATE15_MIN_ATR: float = _get_float("LATE15_MIN_ATR", 2.0)
    # 🌪 Резкий рынок 15m — не ставить (0 — выключено): ATR сейчас ≥ LATE15_HOT_ATR_X × ATR 15 минут назад или цена
    # за 10 минут уже ушла в сторону ставки на ≥ LATE15_HOT_MOVE_PCT %. По архиву 15m: ATR ×2 убирает ~12% ставок
    # (в т.ч. проигрыш 02.12 после взрыва волатильности); порог 5m (×1.7 или 0.45%) на 15m режет 38% и в минус.
    LATE15_HOT_ATR_X: float = _get_float("LATE15_HOT_ATR_X", 2.0)
    LATE15_HOT_MOVE_PCT: float = _get_float("LATE15_HOT_MOVE_PCT", 0.0)
    # Сумма входа 15m — одна для теста и реальной ставки (не меньше 5 акций): фиксированная, USDC, или, если
    # LATE15_STAKE_PCT > 0, — % от банка (свободный баланс кошелька, не читается — банк вручную из ⚙️; банк
    # неизвестен — фиксированная). И кнопкой 💵 в ⏱ 15m: «30» — $30, «5%» — 5% банка.
    LATE15_STAKE_USDC: float = _get_float("LATE15_STAKE_USDC", 5.0)
    LATE15_STAKE_PCT: float = _get_float("LATE15_STAKE_PCT", 0.0)
    # true — реальные ставки 15m сразу после старта (идут, только когда бот в 🔴 LIVE); по умолчанию — только
    # тест, реальные включаются кнопкой в ⏱ 15m
    LATE15_LIVE: bool = _get_bool("LATE15_LIVE", False)
    # ➕ Докупка 15m: после ставки цена нашей стороны опустилась до уровня — покупка не дороже него (каждый
    # уровень — раз за окно). Тестовая — всегда, пока включена; реальная — если по окну есть реальная ставка 15m.
    LATE15_ADDON_ON: bool = _get_bool("LATE15_ADDON_ON", True)
    LATE15_ADDON_LEVELS: str = os.getenv("LATE15_ADDON_LEVELS", "0.95,0.94,0.93,0.92,0.91,0.90")
    # Сумма на уровень: фиксированная, USDC, или, если LATE15_ADDON_PCT > 0, — % от банка (как у ставки 15m).
    # Реальная — не меньше 5 акций (при уровне 0.95 это ~$4.76).
    LATE15_ADDON_USDC: float = _get_float("LATE15_ADDON_USDC", 5.0)
    LATE15_ADDON_PCT: float = _get_float("LATE15_ADDON_PCT", 0.0)
    # Путь окна 15m: с REC15_FROM_SEC секунд до конца (900 — всё окно) каждые REC15_STEP_SEC секунд
    # (до REC_TO_SEC, хранится REC_KEEP_DAYS дней — как у 5m)
    REC15_FROM_SEC: int = _get_int("REC15_FROM_SEC", 900)
    REC15_STEP_SEC: float = _get_float("REC15_STEP_SEC", 3.0)

    # --- ATR: Wilder по 1-минутным свечам Binance (как в прежних 5m-ботах) ---
    ATR_PERIOD: int = _get_int("ATR_PERIOD", 7)
    ATR_REFRESH_SEC: float = _get_float("ATR_REFRESH_SEC", 10.0)
    BINANCE_BASE_URL: str = os.getenv("BINANCE_BASE_URL", "https://api.binance.com")
    BINANCE_FUTURES_URL: str = os.getenv("BINANCE_FUTURES_URL", "https://fapi.binance.com")

    # --- Цена Chainlink (по ней Polymarket решает исход): страйк и текущая цена ---
    CHAINLINK_MAX_AGE_SEC: float = _get_float("CHAINLINK_MAX_AGE_SEC", 5.0)
    CHAINLINK_USE_POLYBOLT: bool = _get_bool("CHAINLINK_USE_POLYBOLT", True)
    CHAINLINK_POLYBOLT_URL: str = os.getenv("CHAINLINK_POLYBOLT_URL", "wss://ws-live-v2.polymarket.com/ws")
    CHAINLINK_USE_RTDS: bool = _get_bool("CHAINLINK_USE_RTDS", True)
    CHAINLINK_RTDS_URL: str = os.getenv("CHAINLINK_RTDS_URL", "wss://ws-live-data.polymarket.com")
    POLY_API_KEY: str = os.getenv("POLY_API_KEY", "")
    POLY_API_SECRET: str = os.getenv("POLY_API_SECRET", "")
    POLY_API_PASSPHRASE: str = os.getenv("POLY_API_PASSPHRASE", "")

    # --- Polymarket / CLOB ---
    POLY_HOST: str = os.getenv("POLY_HOST", "https://clob.polymarket.com")
    GAMMA_HOST: str = os.getenv("GAMMA_HOST", "https://gamma-api.polymarket.com")
    POLY_CHAIN_ID: int = _get_int("POLY_CHAIN_ID", 137)
    POLY_PRIVATE_KEY: str = os.getenv("POLY_PRIVATE_KEY", "")
    POLY_FUNDER_ADDRESS: str = os.getenv("POLY_FUNDER_ADDRESS", "")
    USE_LIVE_BOOK_STREAM: bool = _get_bool("USE_LIVE_BOOK_STREAM", True)
    FEE_RATE: float = _get_float("FEE_RATE", 0.07)

    # --- 🔁 Запись окон (все монеты): путь цены для подбора времени и монет по архивам ---
    # с REC_FROM_SEC до REC_TO_SEC секунд до конца, каждые REC_STEP_SEC секунд
    REC_FROM_SEC: int = _get_int("REC_FROM_SEC", 270)
    REC_TO_SEC: int = _get_int("REC_TO_SEC", 5)
    REC_STEP_SEC: float = _get_float("REC_STEP_SEC", 2.0)
    REC_KEEP_DAYS: int = _get_int("REC_KEEP_DAYS", 14)

    # --- Telegram ---
    TELEGRAM_BOT_TOKEN: str = os.getenv("TELEGRAM_BOT_TOKEN", "")
    TELEGRAM_CHAT_ID: str = os.getenv("TELEGRAM_CHAT_ID", "")

    # --- BTC Radar: публичные WebSocket-источники, без торговли ---
    RADAR_ENABLED: bool = _get_bool("RADAR_ENABLED", True)

    # --- База и отчёты ---
    DB_PATH: str = os.getenv("DB_PATH", "data/bot.db")
    REPORT_INTERVAL_HOURS: float = _get_float("REPORT_INTERVAL_HOURS", 4.0)
    REPORTS_DIR: str = os.getenv("REPORTS_DIR", "data/reports")


settings = Settings()
