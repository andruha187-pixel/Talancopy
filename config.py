"""
Конфигурация исследовательского бота киберспорта (Polymarket).

Бот НЕ торгует: ключей кошелька нет и не нужно. Он
  1) собирает историю закрытых матчей (CS2, LoL, Dota 2, Valorant…) и цену каждой сделки по ним;
  2) проверяет гипотезы «купить фаворита по 0.90–0.98 ближе к концу игры» (отчёт в Telegram + таблицы);
  3) в живых матчах пишет стакан и счёт и ведёт «бумажные» сделки по правилам-кандидатам.
Всё ниже — стартовые значения; часть меняется кнопками в Telegram и хранится в базе.
"""
import os
from dataclasses import dataclass, field
from dotenv import load_dotenv

load_dotenv()


def _get_bool(name: str, default: bool) -> bool:
    val = os.getenv(name)
    if val is None or val.strip() == "":
        return default
    return val.strip().lower() in ("1", "true", "yes", "on")


def _get_float(name: str, default: float) -> float:
    val = os.getenv(name)
    return float(val) if val not in (None, "") else default


def _get_int(name: str, default: int) -> int:
    val = os.getenv(name)
    return int(val) if val not in (None, "") else default


def _csv(raw: str) -> list:
    return [a.strip().lower() for a in (raw or "").split(",") if a.strip()]


@dataclass
class Settings:
    # --- Telegram и база ---
    TELEGRAM_BOT_TOKEN: str = os.getenv("TELEGRAM_BOT_TOKEN", "")
    TELEGRAM_CHAT_ID: str = os.getenv("TELEGRAM_CHAT_ID", "")
    DB_PATH: str = os.getenv("DB_PATH", "data/esports.db")
    EXPORT_DIR: str = os.getenv("EXPORT_DIR", "data/export")

    # --- Адреса Polymarket (публичные, без ключей) ---
    GAMMA_URL: str = os.getenv("GAMMA_URL", "https://gamma-api.polymarket.com")
    DATA_URL: str = os.getenv("DATA_URL", "https://data-api.polymarket.com")
    CLOB_URL: str = os.getenv("CLOB_URL", "https://clob.polymarket.com")
    SPORTS_WS_URL: str = os.getenv("SPORTS_WS_URL", "wss://sports-api.polymarket.com/ws")

    # --- Какие рынки считаем киберспортом ---
    ESPORTS_TAG_SLUG: str = os.getenv("ESPORTS_TAG_SLUG", "esports")
    # коды игр в /sports и в начале slug события (cs2-navi-faze-2026-…)
    ESPORTS_CODES: list = field(default_factory=lambda: _csv(os.getenv(
        "ESPORTS_CODES",
        "cs2,csgo,lol,dota2,val,valorant,ow,overwatch,r6,r6siege,rl,rocketleague,cod,codmw,sc2,mlbb,hok,pubg,apex,kog")))

    # --- История ---
    AUTO_BACKFILL: bool = _get_bool("AUTO_BACKFILL", True)     # при первом запуске сразу грузим историю
    BACKFILL_DAYS: int = _get_int("BACKFILL_DAYS", 60)         # сколько дней назад
    MAX_TRADE_PAGES: int = _get_int("MAX_TRADE_PAGES", 60)     # по 1000 сделок; больше — рынок помечаем «обрезан»
    TRADES_MIN_USD: float = _get_float("TRADES_MIN_USD", 1.0)  # сделки меньше $1 — шум, не грузим
    REFRESH_HOURS: int = _get_int("REFRESH_HOURS", 6)          # дозагрузка свежих матчей

    # --- Правило входа для отчёта и бумаги (меняется кнопками) ---
    BAND_LO: float = _get_float("BAND_LO", 0.90)
    BAND_HI: float = _get_float("BAND_HI", 0.98)
    CONFIRM_SEC: int = _get_int("CONFIRM_SEC", 30)     # цена держится ≥ нижней границы N секунд → входим
    SLIP: float = _get_float("SLIP", 0.01)             # запас к цене сделки на спред/проскальзывание
    FEE_RATE: float = _get_float("FEE_RATE", 0.05)     # тейкер: 0.05·p·(1−p) за акцию (спорт/киберспорт)
    SETTLE_PRICE: float = _get_float("SETTLE_PRICE", 0.99)  # цена ≥ этой до самого конца — исход уже решён
    STAKE_USD: float = _get_float("STAKE_USD", 100.0)       # условная ставка в отчёте и на бумаге

    # --- Ранний рывок фаворита: правила F и G (бумага + блок в отчёте) ---
    # Фаворит до матча (последняя цена перед началом по расписанию) в коридоре [PRE_LO; PRE_HI); в первые
    # WINDOW_MIN минут его цена выросла на RISE (F) или RISE_G (G) → покупаем его и держим до конца.
    # Только «матч целиком» и 1-я карта. Архив 60 дн.: F ≈ +2.6%, G ≈ +1.4% (плюс в обеих половинах); фаворит ≥0.80 — минус.
    EARLY_ON: bool = _get_bool("EARLY_ON", True)
    EARLY_PRE_LO: float = _get_float("EARLY_PRE_LO", 0.65)
    EARLY_PRE_HI: float = _get_float("EARLY_PRE_HI", 0.80)
    EARLY_WINDOW_MIN: float = _get_float("EARLY_WINDOW_MIN", 30.0)
    EARLY_RISE_F: float = _get_float("EARLY_RISE_F", 0.10)
    EARLY_RISE_G: float = _get_float("EARLY_RISE_G", 0.15)
    EARLY_MAX_ASK: float = _get_float("EARLY_MAX_ASK", 0.97)  # к исполнению ask выше — сделка «упущена»

    # --- Живые матчи ---
    LIVE_ON: bool = _get_bool("LIVE_ON", True)
    LIVE_DISCOVERY_SEC: int = _get_int("LIVE_DISCOVERY_SEC", 90)
    BOOK_POLL_SEC: float = _get_float("BOOK_POLL_SEC", 3.0)
    LIVE_LOOKBACK_H: float = _get_float("LIVE_LOOKBACK_H", 8.0)   # матч начался не раньше N часов назад
    LIVE_LEAD_MIN: float = _get_float("LIVE_LEAD_MIN", 15.0)      # … или начнётся в ближайшие N минут
    PAPER_ON: bool = _get_bool("PAPER_ON", True)
    PAPER_NOTIFY: bool = _get_bool("PAPER_NOTIFY", True)
    PAPER_MIN_DELAY_SEC: float = _get_float("PAPER_MIN_DELAY_SEC", 2.0)  # своя реакция + сеть, к задержке рынка
    SPORTS_WS_ON: bool = _get_bool("SPORTS_WS_ON", True)
    BOOKS_KEEP_DAYS: int = _get_int("BOOKS_KEEP_DAYS", 45)
    DAILY_REPORT_HOUR_UTC: int = _get_int("DAILY_REPORT_HOUR_UTC", 6)


settings = Settings()
