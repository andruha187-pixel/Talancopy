"""
Точка входа 🧪 мейкер-бота (тест без денег).

Фоновые задачи:
  - book_stream    — живой стакан Polymarket и лента сделок (WebSocket);
  - chainlink_feed — цена Chainlink: страйк, исход окна, запасной источник для защиты;
  - atr_feed       — ATR по 1-минутным свечам Binance (порог защиты);
  - binance_ws     — быстрая цена Binance для 🛡 защиты от рывков;
  - maker          — заявки, исполнения, итог окон;
  - reporting      — итог за сутки сообщением, чистка старого журнала;
  - Telegram       — меню: 📊 Статистика, 📤 Файлы, ⚙️ Настройки, ⏸ Пауза.
"""
from __future__ import annotations
import asyncio
import logging
import time

from src import atr_feed, binance_ws, book_stream, chainlink_feed, maker, reporting, runtime_state, storage, telegram_ui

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
                text += ("\n\n🔄 Обновление теста: после исполнения на стороне — пауза (5m 30 с, 15m 60 с), "
                         "«продавец в стакане» больше не считается исполнением, варианты теперь A, C, E, F. "
                         "Результаты первого теста — в 📊 отдельно (A1–D1), с новыми их не сравнивать.")
            await telegram_ui.notify(text)
        except Exception as exc:  # noqa: BLE001
            log.warning("Стартовое сообщение не ушло: %s", exc)
        jobs = [book_stream.run_forever(), chainlink_feed.run_forever(), atr_feed.run_forever(),
                binance_ws.run_forever(), maker.run_forever(), reporting.daily_loop(telegram_ui.notify)]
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
