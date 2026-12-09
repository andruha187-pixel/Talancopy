"""
Точка входа. v8.0 — 🔎 сканер кошельков: ищет на крипто-рынках Up/Down Polymarket кошельки, которые стабильно
зарабатывают, разбирает их сделки и наблюдает за выбранными. Ничего не покупает.

Фоновые задачи:
  - wallets  — рынки (Gamma) → сделки (Data API) → оценка → 🔬 паспорта → ⭐ наблюдение → сводка, чистка базы;
  - Telegram — меню: 🏆 Топ, ⭐ Наблюдение, 📡 Сканер, 📋 Критерии, 📤 Файлы, ⏸ Пауза.
Модули мейкера (maker, live, book_stream, sports, …) остались в папке, но не запускаются.
"""
from __future__ import annotations
import asyncio
import logging
import time

from src import runtime_state, selfcheck, storage, telegram_ui, wallets

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)          # иначе каждый запрос к API — строка в логе
log = logging.getLogger("polymarket-wallet-scanner")


async def _check_api() -> None:
    try:
        await telegram_ui.notify(await wallets.api_check())
    except Exception as exc:  # noqa: BLE001
        log.warning("Проверка API: %s", exc)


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
        check = asyncio.create_task(_check_api())                      # 🔌 сразу видно, отвечают ли API
        task = asyncio.create_task(wallets.run_forever(telegram_ui.notify))
        try:
            await task
        finally:
            check.cancel()
            task.cancel()
            await app.updater.stop()
            await app.stop()


if __name__ == "__main__":
    asyncio.run(main())
