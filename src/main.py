"""
Точка входа 🧪 мейкер-бота (тест без денег).

Фоновые задачи:
  - book_stream    — живой стакан Polymarket и лента сделок (WebSocket);
  - chainlink_feed — цена Chainlink: страйк, исход окна, запасной источник для защиты;
  - atr_feed       — ATR по 1-минутным свечам Binance (порог защиты);
  - binance_ws     — быстрая цена Binance для 🛡 защиты от рывков;
  - maker          — воображаемые заявки вариантов, исполнения, итог окон;
  - live           — 💰 реальные заявки одного варианта (по умолчанию выключено);
  - reporting      — итог за сутки сообщением, чистка старого журнала;
  - speed          — 📶 замер скорости: запрос к бирже, опоздание потоков, задержка цикла;
  - sports         — 🏟 спорт, шаг 1: поток матчей, рынки идущих игр, их стаканы и сделки (без денег);
  - Telegram       — меню: 📊 Статистика, 📤 Файлы, ⚙️ Настройки, ⏸ Пауза, 💰, 📶 Скорость.
"""
from __future__ import annotations
import asyncio
import logging
import time

from src import (atr_feed, binance_ws, book_stream, chainlink_feed, live, maker, race, reporting, runtime_state,
                 selfcheck, speed, sports, storage, telegram_ui)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("polymarket-maker-bot")


async def main():
    storage.init_db()
    runtime_state.reset_cache()
    migrated = runtime_state.migrate(time.time())
    app = telegram_ui.build_app()
    async with app:
        await app.start()
        await app.updater.start_polling()
        try:
            text = telegram_ui.startup_text()
            if migrated:
                text += "\n\n" + migrated
            sc = selfcheck.check()
            if sc:
                text += "\n\n" + sc
            await telegram_ui.notify(text)
        except Exception as exc:  # noqa: BLE001
            log.warning("Стартовое сообщение не ушло: %s", exc)
        live.set_notifier(telegram_ui.notify)
        book_stream.add_listener(speed.on_pm_book)          # 📶 замер скорости потоков
        book_stream.add_trade_listener(speed.on_pm_trade)
        binance_ws.add_listener(speed.on_binance)
        binance_ws.add_listener(race.on_spot)                # 🏁 гонка потоков: кто раньше приносит рывок
        book_stream.add_listener(race.on_pm_book)
        book_stream.add_trade_listener(sports.on_trade)      # 🏟 сделки на рынках идущих матчей
        book_stream.add_listener(sports.on_book)             # 🏟 🎯 стакан матчей вокруг смены счёта
        jobs = [book_stream.run_forever(), chainlink_feed.run_forever(), atr_feed.run_forever(),
                binance_ws.run_forever(), maker.run_forever(), live.run_forever(),
                reporting.daily_loop(telegram_ui.notify), speed.loop_probe(), race.run_forever(),
                sports.run_forever()]
        tasks = [asyncio.create_task(j) for j in jobs]
        try:
            await asyncio.gather(*tasks)
        finally:
            for t in tasks:
                t.cancel()
            await app.updater.stop()
            await app.stop()


if __name__ == "__main__":
    asyncio.run(main())
