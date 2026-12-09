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
    # A — лучшая цена покупки, обе стороны; F — фаворит от 0.60 (оба «медленные», как раньше — для сравнения);
    # G — как A, но быстрые (снимают заявку стороны по рывку Binance за ~1 с, переставляют за 0.3 с);
    # H — как F, но быстрые; I — как G, и только когда покупателей на лучшей цене не меньше imb_min.
    # C, E (тест v2), B, D (первый тест) — выключены. 🔫 T, U, V (v6.9) — снайперы-тейкеры: на рывке Binance
    # покупают выигрывающую сторону по старой цене продажи (T — наша задержка, U — 0.05 с, V — +2 тика)
    MAKER_VARIANTS: str = os.getenv("MAKER_VARIANTS", "A,I,J,K,L,M,N,P,S,T,U,V")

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
    MAKER_LOOP_SEC: float = _get_float("MAKER_LOOP_SEC", 0.1)
    # ⚡ Быстрые варианты (G, H, I): цена Binance за FAST_WINDOW_SEC ушла против стороны на ≥ FAST_GUARD_ATR × ATR(1m)
    # — заявку этой стороны снимаем (снятие доходит до биржи через MAKER_CANCEL_LATENCY_SEC — до этого её ещё
    # могут исполнить) и не ставим FAST_COOLDOWN_SEC секунд; переставляют не чаще раза в FAST_REQUOTE_SEC
    FAST_GUARD_ATR: float = _get_float("FAST_GUARD_ATR", 0.15)
    FAST_WINDOW_SEC: float = _get_float("FAST_WINDOW_SEC", 1.0)
    FAST_COOLDOWN_SEC: float = _get_float("FAST_COOLDOWN_SEC", 2.0)
    FAST_REQUOTE_SEC: float = _get_float("FAST_REQUOTE_SEC", 0.3)
    MAKER_CANCEL_LATENCY_SEC: float = _get_float("MAKER_CANCEL_LATENCY_SEC", 0.2)
    # Тень реала S: задержки биржи (от решения до ответа), пока реал их не намерил; потом — намеренные медианы
    SHADOW_PLACE_LAT: float = _get_float("SHADOW_PLACE_LAT", 0.5)
    SHADOW_CANCEL_LAT: float = _get_float("SHADOW_CANCEL_LAT", 0.5)
    # Вариант I: ставить, только если покупателей на лучшей цене своей стороны ≥ IMB_MIN от (покупатели + продавцы)
    IMB_MIN: float = _get_float("IMB_MIN", 0.4)

    # --- 💰 Реальные заявки (по умолчанию ВЫКЛЮЧЕНО; включается кнопкой 💰 в Telegram) ---
    # Повторяют один вариант (LIVE_VARIANT) на выбранных рынках (LIVE_MARKETS: «btc:5m,btc:15m») настоящими
    # лимитками «только мейкер». Размер — акций в заявке; лимиты — на сторону и $ на окно; стоп по убытку за сутки.
    LIVE_ON: bool = _get_bool("LIVE_ON", False)
    LIVE_VARIANT: str = os.getenv("LIVE_VARIANT", "J")
    LIVE_MARKETS: str = os.getenv("LIVE_MARKETS", "btc:5m")
    LIVE_SIZE: float = _get_float("LIVE_SIZE", 5.0)
    LIVE_MAX_SHARES: float = _get_float("LIVE_MAX_SHARES", 10.0)
    LIVE_MAX_USD: float = _get_float("LIVE_MAX_USD", 8.0)
    LIVE_DAY_LOSS: float = _get_float("LIVE_DAY_LOSS", 10.0)
    LIVE_MIN_BALANCE: float = _get_float("LIVE_MIN_BALANCE", 10.0)
    # Переставлять реальную заявку не чаще раза в N секунд; проверять исполнение раз в N секунд
    LIVE_REQUOTE_SEC: float = _get_float("LIVE_REQUOTE_SEC", 2.0)
    # …а у быстрых вариантов (G, H, I) — не чаще раза в столько секунд (как в тесте: держаться у лучшей цены)
    LIVE_FAST_REQUOTE_SEC: float = _get_float("LIVE_FAST_REQUOTE_SEC", 0.5)
    LIVE_POLL_SEC: float = _get_float("LIVE_POLL_SEC", 0.5)
    LIVE_LOOP_SEC: float = _get_float("LIVE_LOOP_SEC", 0.05)       # шаг цикла реала
    # «Пульс» биржи: пока бот жив, шлёт его раз в 5 с; пропал на 10 с — биржа сама снимает ВСЕ заявки этого ключа
    LIVE_HEARTBEAT: bool = _get_bool("LIVE_HEARTBEAT", True)
    # Погашать выигрыш автоматически после итога окна
    LIVE_REDEEM: bool = _get_bool("LIVE_REDEEM", False)       # выигрыш забираешь сам на сайте (Claim)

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
    # 🏁 Гонка потоков (только замер): кто раньше приносит рывок BTC — фьючерсы Binance, лучшая цена, Coinbase,
    # стакан Polymarket. RACE_K_BIG — большой рывок, доля ATR(1m) за 1 с; малый — порог ⚡ варианта реала.
    RACE_ON: bool = os.getenv("RACE_ON", "true").lower() in ("1", "true", "yes", "on")
    # v6.8: тест берёт у всех вариантов настоящие задержки биржи (постановка, снятие, перестановка, снятие на
    # рывке — замер реала); false — как раньше (MAKER_LATENCY_SEC / MAKER_CANCEL_LATENCY_SEC, только у ⚡)
    PAPER_REAL_LAT: bool = os.getenv("PAPER_REAL_LAT", "true").lower() in ("1", "true", "yes", "on")
    # 🔫 Комиссия тейкера (снайперы T/U/V): fee × p × (1 − p) на акцию. С 21.11.2026 у BTC 5m/15m Up/Down — 0.05,
    # у прочей крипты — 0.01; мейкер не платит.
    TAKER_FEE_BTC: float = _get_float("TAKER_FEE_BTC", 0.05)
    TAKER_FEE_OTHER: float = _get_float("TAKER_FEE_OTHER", 0.01)
    # 🔫 Лимит снайпера на окно ($ на обе стороны; заявка — MAKER_SIZE акций): у мейкеров $30, но больших рывков
    # ~6 в минуту — с таким лимитом снайпер стрелял бы только в начале окна
    SNIPE_MAX_USD: float = _get_float("SNIPE_MAX_USD", 100.0)
    # 🔫 Удержание тейкера биржей, с — если у рынка нет поля takerDelayMs (по документации сейчас 150 мс)
    TAKER_DELAY_SEC: float = _get_float("TAKER_DELAY_SEC", 0.15)
    # 🔫 Снайпер не покупает дешевле (на бумаге покупки по 0.0–0.2 теряли 44–67%; минимум заявки $1 — 10 акций по 0.10)
    SNIPE_MIN_PRICE: float = _get_float("SNIPE_MIN_PRICE", 0.20)
    # 🧪 Пробные заявки для замера задержек (FAK-покупка по 0.01 — не исполняется): на рывке не чаще, спокойно — раз в
    PROBE_JUMP_COOL_SEC: float = _get_float("PROBE_JUMP_COOL_SEC", 10.0)
    PROBE_CALM_SEC: float = _get_float("PROBE_CALM_SEC", 30.0)
    # 🏟 Спорт, шаг 1 (сбор данных без денег): сколько рынков матчей слушать, сколько на матч, сколько матчей одной
    # лиги (чтобы увидеть разные лиги), как часто снимок стакана, рынки с объёмом меньше — пропускаем; в выгрузке —
    # последние N дней снимков и сделок
    SPORT_MAX_MARKETS: int = _get_int("SPORT_MAX_MARKETS", 30)
    SPORT_PER_GAME: int = _get_int("SPORT_PER_GAME", 2)
    SPORT_PER_LEAGUE: int = _get_int("SPORT_PER_LEAGUE", 3)
    SPORT_SNAP_SEC: float = _get_float("SPORT_SNAP_SEC", 5.0)
    SPORT_MIN_VOLUME: float = _get_float("SPORT_MIN_VOLUME", 2000.0)
    SPORT_EXPORT_DAYS: float = _get_float("SPORT_EXPORT_DAYS", 2.0)
    RACE_BOOKTICKER: bool = os.getenv("RACE_BOOKTICKER", "true").lower() in ("1", "true", "yes", "on")
    RACE_K_BIG: float = float(os.getenv("RACE_K_BIG", "0.15"))
    RACE_PM_SMALL: float = float(os.getenv("RACE_PM_SMALL", "0.015"))
    RACE_PM_BIG: float = float(os.getenv("RACE_PM_BIG", "0.03"))
    # Фьючерсы Binance с 2026 делят потоки по путям: лучшая цена (bookTicker) — /public, сделки (aggTrade) — /market;
    # соединение без пути получает только /public (поэтому в v6.7 сделки фьючерсов не приходили).
    BINANCE_FUT_PUBLIC_WS_URL: str = os.getenv("BINANCE_FUT_PUBLIC_WS_URL", "wss://fstream.binance.com/public/stream")
    BINANCE_FUT_MARKET_WS_URL: str = os.getenv("BINANCE_FUT_MARKET_WS_URL", "wss://fstream.binance.com/market/stream")
    COINBASE_WS_URL: str = os.getenv("COINBASE_WS_URL", "wss://ws-feed.exchange.coinbase.com")
    COINBASE_ADV_WS_URL: str = os.getenv("COINBASE_ADV_WS_URL", "wss://advanced-trade-ws.coinbase.com")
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

    # --- 🔎 Сканер кошельков (v8.0): кто стабильно зарабатывает на крипте Up/Down ---
    DATA_API_HOST: str = os.getenv("DATA_API_HOST", "https://data-api.polymarket.com")
    # Какие монеты и таймфреймы смотреть (часовые и дневные — у Polymarket не по всем монетам)
    SCAN_COINS: str = os.getenv("SCAN_COINS", "btc,eth,sol,xrp,doge,hype,bnb")
    SCAN_TFS: str = os.getenv("SCAN_TFS", "5m,15m,1h,4h,1d")
    # Сколько дней истории оцениваем (и сколько догружаем назад после запуска)
    SCAN_DAYS: int = _get_int("SCAN_DAYS", 30)
    # Сделки меньше этой суммы ($) не берём — пыль от мелких кошельков
    SCAN_MIN_FILL_USD: float = _get_float("SCAN_MIN_FILL_USD", 1.0)
    # Запросов в секунду: Data API (сделки) и Gamma (рынки); на 429 бот сам ждёт и замедляется. Предел Polymarket —
    # 20/с на сделки и 30/с на рынки; держим ниже: на том же сервере торговые боты, им нужна скорость
    SCAN_RPS: float = _get_float("SCAN_RPS", 5.0)
    GAMMA_RPS: float = _get_float("GAMMA_RPS", 4.0)
    # Рынков в одном запросе сделок (максимум Data API — 20) и предел страниц на запрос
    SCAN_BATCH: int = _get_int("SCAN_BATCH", 20)
    SCAN_MAX_PAGES: int = _get_int("SCAN_MAX_PAGES", 300)
    # Отбор «прибыльной стратегии» (кошелёк × таймфрейм) за SCAN_DAYS дней:
    #   рынков не меньше SCAN_NEED по таймфрейму, вложено от SCAN_MIN_COST $, прибыль от SCAN_MIN_ROI % к вложенному,
    #   проверка на везение t ≥ SCAN_MIN_T (средняя прибыль на рынок / её разброс × √N), дней в плюсе от
    #   SCAN_MIN_GOOD_DAYS %, просадка не больше SCAN_MAX_DD % прибыли; плюс и в первой, и во второй половине
    SCAN_NEED: str = os.getenv("SCAN_NEED", "5m:100,15m:60,1h:40,4h:20,1d:10")
    SCAN_MIN_COST: float = _get_float("SCAN_MIN_COST", 1000.0)
    SCAN_MIN_ROI: float = _get_float("SCAN_MIN_ROI", 2.0)
    SCAN_MIN_T: float = _get_float("SCAN_MIN_T", 3.0)
    SCAN_MIN_GOOD_DAYS: float = _get_float("SCAN_MIN_GOOD_DAYS", 60.0)
    SCAN_MAX_DD: float = _get_float("SCAN_MAX_DD", 50.0)
    SCORE_EVERY_MIN: float = _get_float("SCORE_EVERY_MIN", 30.0)
    # 🔬 Паспорт стратегии: лучшим SCAN_PROFILE_TOP и всем ⭐ — все их сделки за PROFILE_DAYS дней (и мейкерские)
    SCAN_PROFILE_TOP: int = _get_int("SCAN_PROFILE_TOP", 15)
    PROFILE_DAYS: int = _get_int("PROFILE_DAYS", 7)
    PROFILE_EVERY_H: float = _get_float("PROFILE_EVERY_H", 12.0)
    PROFILE_MAX_PAGES: int = _get_int("PROFILE_MAX_PAGES", 60)
    # ⭐ Наблюдение: как часто проверять сделки выбранных кошельков, сколько кошельков максимум
    WATCH_POLL_SEC: float = _get_float("WATCH_POLL_SEC", 60.0)
    WATCH_MAX: int = _get_int("WATCH_MAX", 20)
    # Отчёт с топом — раз в N часов (0 — не присылать); сколько дней хранить итоги сканера
    SCAN_REPORT_EVERY_H: float = _get_float("SCAN_REPORT_EVERY_H", 4.0)
    SCAN_KEEP_DAYS: int = _get_int("SCAN_KEEP_DAYS", 40)


settings = Settings()
