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


VARIANT_KEYS = "AGIJKLMNPSTUVFHCEBD"
SCHEMA = 15                     # 2 — пауза (06.12); 3 — быстрые G/H/I; 4 — J, K; 5 — тень реала S; 6 — L, реал J;
                                # 7 — реал не видит себя в стакане (v6.5); 8 — точное время исполнений (v6.6);
                                # 9 — гонка потоков (v6.7); 10 — честная бумага: настоящие задержки, M/N/P (v6.8)
                                # 11 — снайперы-тейкеры T/U/V (v6.9); 12 — удержание тейкера, реал-снайпер (v7.0)
                                # 13 — замер «где наша секунда», итог окна по средним Chainlink (v7.1)
                                # 14 — 🏟 спорт, шаг 1: сбор данных по матчам (v7.2)
                                # 15 — 🔎 сканер кошельков (v8.0): мейкер, реал, спорт и пробы выключены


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
        "live_variant": (settings.LIVE_VARIANT or "J").strip().upper()[:1] or "J",
        "live_markets": _markets(settings.LIVE_MARKETS) or ["btc:5m"],
        "live_size": float(settings.LIVE_SIZE),
        "live_max_shares": float(settings.LIVE_MAX_SHARES),
        "live_max_usd": float(settings.LIVE_MAX_USD),
        "live_day_loss": float(settings.LIVE_DAY_LOSS),
        "probe_on": False,                  # 🧪 пробные заявки для замера задержек (📶)
        "sport_on": True,                   # 🏟 сбор данных по идущим матчам (без денег)
        "scan_on": True,                    # 🔎 сканер кошельков (v8.0): ⏸ пауза в меню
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


SNIPERS = ["T", "U", "V"]
SNIPER_NEWS = ("🔫 Обновление v6.9 — снайперы. Реал терял деньги на рывках Binance: пока снятие его заявки шло до "
               "биржи, её забирали снайперы — это они зарабатывают на том, что стакан Polymarket отстаёт от Binance "
               "(в трети больших рывков он не сдвинулся и через 0.4 с). Проверяем, можем ли так же мы. Новые "
               "варианты-тейкеры (без денег): T — рывок Binance ≥0.15 ATR за 1 с → покупаем выигрывающую сторону по "
               "цене продажи, которая была в момент рывка; заявка доходит до биржи с нашей настоящей задержкой на "
               "рывке, и купим только то, что к этому моменту ещё лежит по этой цене. U — то же, но с задержкой "
               "0.05 с (столько дала бы идеальная скорость). V — как T, но доплачивает до 2 тиков. Комиссия "
               "тейкера (0.05 × p × (1 − p) на акцию) уже в цене. Мейкерские варианты не менялись. В 📶 — сколько "
               "выстрелов попало. Реал не нужен: дай поработать 3–4 часа и пришли 📤.")


V70_NEWS = ("🔫 Обновление v7.0. 1) Бумажные снайперы T, U, V теперь учитывают удержание биржи: Polymarket держит "
            "заявку, которая сразу исполнится, 150–250 мс (у каждого рынка — поле takerDelayMs) и только потом "
            "сводит со стаканом — за это время мейкеры успевают снять старые цены. В v6.9 бумага этого не знала. "
            "Сколько держит биржа — в 📶. 2) Реал может быть снайпером: 💰 → «Вариант ▸» до T → включить. Он "
            "стреляет в тот же момент и по той же цене, что бумажный T, — заявкой FAK с потолком цены (дороже не "
            "купит, что не исполнилось — отменяется); 5 акций, лимиты окна и стоп за сутки — как были. Задержки "
            "настоящих выстрелов бот сразу отдаёт бумажному T — после 20 выстрелов бумага стреляет с настоящей "
            "скоростью. Сравниваем R (реал) с T в 📊.")


V71_NEWS = ("⏱ Обновление v7.1 — ищем, где теряется наша секунда. 1) 📶 показывает задержки отдельно на рывках "
            "и в спокойное время: насколько занят сам бот, насколько поздно приходят стакан Polymarket и сделки "
            "Binance. 2) 🧪 Пробные заявки (кнопка в 📶): покупка по 0.01 — дешевле любой продажи, поэтому не "
            "исполняется и денег не тратит; бот делит время на «ждали, пока бот освободится», «подпись» и «сеть и "
            "биржа». Включи их, дай поработать 1–2 часа и пришли 📤 и снимок 📶. 3) Итог окна теперь по правилу "
            "Polymarket: средняя цена Chainlink за последние 30 с окна (15m — 60 с) против такой же средней на конце "
            "прошлого окна. Если официальный итог всё же другой — придёт сообщение «Исправление итога». 4) 📊 больше "
            "не замораживает бота. 5) Снайпер не покупает дешевле 0.20. Реал не включай.")


V72_NEWS = ("🏟 Обновление v7.2 — спорт, шаг 1: сбор данных без денег. Бот слушает поток матчей Polymarket и "
            "стаканы рынков идущих игр (до 30 рынков, не больше 3 матчей одной лиги): задержку тейкеров у каждого "
            "рынка, спред, сделки и 🎯 что делает стакан за минуту до и полторы после смены счёта. Ничего не "
            "покупает. Сводка — кнопка 🏟 Спорт в меню. 🧪 Пробные заявки выключены — замер задержек закончен. "
            "Через сутки пришли 📤 — по данным решим, где у мейкера есть шанс собрать пару исходов дешевле $1.")


V80_NEWS = ("🔎 Обновление v8.0 — бот стал сканером кошельков. Мейкер, реальные заявки и сбор спорта выключены. "
            "Бот перебирает закрытые крипто-рынки Up/Down (5 мин, 15 мин, час, 4 часа, день; BTC, ETH, SOL, XRP, "
            "DOGE, HYPE, BNB) за последние 30 дней, считает по каждому кошельку итог с комиссией и ищет тех, кто "
            "зарабатывает стабильно, а не на удаче (📋 Критерии). Лучшим составляет 🔬 паспорт: когда входит, по "
            "какой цене, насколько цена ушла от страйка, держит ли до конца. История набирается примерно сутки — "
            "смотри 📡 Сканер. Через сутки пришли 📤 Файлы — разберём лучших и попробуем повторить.")


def migrate(now: float) -> str:
    """v8.0: всё торговое выключаем (main.py его и не запускает — это на случай отката), включаем сканер."""
    cur = storage.get_setting("schema")
    if cur == SCHEMA:
        return ""
    old = _migrate_v7(now) if cur != 14 else ""
    for k in ("on", "live_on", "sport_on", "probe_on"):
        set(k, False)
    storage.set_setting("schema", SCHEMA)
    storage.set_setting("schema_since", now)
    return V80_NEWS if (cur is not None or old) else ""


def _migrate_v7(now: float) -> str:
    """Обновление схемы. 1→: исполнения первого теста (без паузы) — в отдельные варианты A1/B1/C1/D1, варианты и
    паузы — новые по умолчанию. 2/3→4: включить варианты v5 (A, G, I, J, K), реал — на I, если его не меняли.
    Возвращает текст для стартового сообщения ("" — ничего не менялось)."""
    cur = storage.get_setting("schema")
    if cur == SCHEMA:
        return ""
    c = storage.conn()
    if cur == 13:
        set("probe_on", False)                      # 🧪 замер задержек v7.1 закончен — пробы больше не нужны
        storage.set_setting("schema", SCHEMA)
        return V72_NEWS
    if cur == 12:
        storage.set_setting("schema", SCHEMA)
        return V72_NEWS + "\n\n" + V71_NEWS
    if cur == 11:
        storage.set_setting("schema", SCHEMA)
        return V72_NEWS + "\n\n" + V71_NEWS + "\n\n" + V70_NEWS
    if cur == 10:
        on = get("variants")
        set("variants", [v for v in VARIANT_KEYS if v in list(on) + SNIPERS])
        storage.set_setting("schema", SCHEMA)
        return V72_NEWS + "\n\n" + V71_NEWS + "\n\n" + V70_NEWS + "\n\n" + SNIPER_NEWS
    if cur in (8, 9):
        on = get("variants")
        set("variants", [v for v in VARIANT_KEYS if v in list(on) + ["M", "N", "P"] + SNIPERS])
        storage.set_setting("schema", SCHEMA)
        storage.set_setting("schema_since", now)
        return V72_NEWS + "\n\n" + V71_NEWS + "\n\n" + V70_NEWS + "\n\n" + SNIPER_NEWS + "\n\n" + ("🧪 Обновление v6.8 — честная бумага. На рывке Binance снятие заявки идёт до биржи 0.38 с (медиана, "
                "бывает и секунды: на бирже толчея), а не 0.15 с, как считал тест, — поэтому бумага «успевала уйти» "
                "от снайперов, а реал нет. Теперь у всех вариантов настоящие задержки биржи по видам (постановка, "
                "снятие, перестановка, снятие на рывке) с разбросом — из замера реала. Добавлены кандидаты: M — как J, "
                "но не перебивает цену (встаёт в очередь), N — на тик ниже лучшей, P — после рывка пауза 10 с. "
                "В 📶 — 🎯 сколько покупок у каждого варианта случилось на рывке против стороны. Блок ⚔️ — с "
                "этого момента. Реал не нужен: дай поработать 3–4 часа и пришли 📤.")
    if cur == 8:
        storage.set_setting("schema", SCHEMA)
        return ("🧪 Обновление v6.7: гонка потоков 🏁 — бот слушает фьючерсы Binance, лучшую цену спота и фьючерсов, "
                "Coinbase и стакан Polymarket и на каждом рывке BTC меряет, кто принёс его первым и на сколько "
                "миллисекунд раньше спота Binance (по нему сейчас защита ⚡). На заявки не влияет — только замер. "
                "Итог — в 📶 Скорость, подробности — race.csv в 📤. Реал можно не включать: дай поработать 2–3 часа "
                "и пришли 📤.")
    if cur == 7:
        storage.set_setting("schema", SCHEMA)
        return ("🧪 Обновление v6.6: реал узнаёт о своих исполнениях из потока биржи — через десятки миллисекунд, "
                "а не сверкой раз в 0.5 с, поэтому время покупок и маркаут реала теперь точные. У каждой покупки "
                "записано, когда она случилась относительно постановки и решения снять, у каждого снятия — какое "
                "именно условие кончилось (в 💰 — «🧾 снимали за 10 мин»). Исправлено: если заявка исполнялась, пока "
                "её снятие ждало очереди, сторона могла замолчать до конца окна. Включи реал на час и пришли 📤.")
    if cur == 6:
        storage.set_setting("schema", SCHEMA)
        storage.set_setting("schema_since", now)
        return ("🧪 Обновление v6.5: нашёл, почему реал хуже своей тени S, — он видел в стакане сам себя. Перебил "
                "цену на тик — его заявка одна на лучшей покупке, «чужих покупателей 0» → снимал её через 0.04 с и "
                "через 0.4 с ставил снова (482 постановки за час, в стакане — 3% времени, исполнения — почти только "
                "в худшие моменты). Тест так не может: бумажных заявок в стакане нет. Теперь реал решает по стакану "
                "без своих заявок, а в 💰 видно, сколько заявка стоит в стакане. Тень S берёт задержки биржи со "
                "всем разбросом, а не медианой. Реал не включится, если Polymarket ограничивает страну сервера (📶). "
                "Блок ⚔️ считает с этого момента: смотрим, идёт ли R вровень с S.")
    if cur == 5:
        storage.set_setting("schema", SCHEMA)
        storage.set_setting("schema_since", now)
        reset_cache()
        on = [v for v in get("variants") if v not in ("G", "L")]
        set("variants", [v for v in VARIANT_KEYS if v in on + ["L"]])
        if storage.get_setting("rt:live_variant") in (None, "I", "H", "C"):
            set("live_variant", "J")
        return ("🧪 Обновление v6.2: ночью лидер — J (как I, но ⚡ чувствительнее): с 22:10 +3.9% на BTC 5m, после "
                "его покупок цена растёт на 1.0¢ за 5 с. Реал и его тень S теперь повторяют J. Реал реагирует на "
                "изменение стакана мгновенно, а не раз в 0.2 с. Новый вариант L — J + покупателей ≥70%. "
                "G выключен (⚡ без фильтра почти ничего не даёт), его история в 📊 осталась.")
    if cur == 4:
        storage.set_setting("schema", SCHEMA)
        storage.set_setting("schema_since", now)
        reset_cache()
        on = [v for v in get("variants") if v not in ("G", "L", "S")]
        set("variants", [v for v in VARIANT_KEYS if v in on + ["L", "S"]])
        if storage.get_setting("rt:live_variant") in (None, "I", "H", "C"):
            set("live_variant", "J")
        return ("🧪 Обновление v6: реальные заявки снимаются быстрее (сверка исполнения больше не мешает снятию, "
                "рывок во время постановки снимает заявку сразу после неё), бот меряет задержки биржи. Новый "
                "вариант S — тень реала: правило реального варианта, его лимиты ($8 на окно) и настоящие "
                "задержки биржи. Сравниваем S с R: если они совпадут — тест стал честным. Выигрыши реала "
                "бот больше не пытается забрать сам — забирай на сайте (Claim). Реал и S повторяют J (лидер ночи), "
                "реал реагирует на стакан мгновенно; новый вариант L — J + покупателей ≥70%; G выключен.")
    if cur in (2, 3):
        storage.set_setting("schema", SCHEMA)
        storage.set_setting("schema_since", now)
        reset_cache()
        set("variants", ["A", "I", "J", "K", "L", "S"])   # явно — даже если в Coolify задан старый MAKER_VARIANTS
        if storage.get_setting("rt:live_variant") in (None, "I", "H", "C"):    # реал не перенастраивали — на лидера J
            set("live_variant", "J")
        return ("🧪 Обновление теста v5: I — лидер, он остаётся. Добавлены J (как I, но ⚡ в 3 раза чувствительнее: "
                "почти все оставшиеся плохие покупки — сразу после хода Binance против нас на 0.05–0.15 ATR) и K "
                "(как I, но ставим, только когда покупателей на лучшей цене ≥70%). F и H выключены (фавориты от 0.60 — "
                "худшие), их история в 📊 осталась. Блок ⚔️ считает с этого момента.")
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
