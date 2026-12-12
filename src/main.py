"""
Точка входа киберспорт-бота (исследование, без денег).

Фоновые задачи:
  - backfill  — история закрытых матчей и все сделки по ним (сам догружает новые раз в несколько часов);
  - live      — живые матчи: стакан, бумажные сделки по правилам-кандидатам;
  - sports_ws — счёт живых матчей (карта, счёт по картам);
  - daily     — итог суток в Telegram;
  - Telegram  — меню, отчёт, выгрузки, диагностика.
"""
from __future__ import annotations
import asyncio
import logging
import time

from config import settings
from src import backfill, live, runtime_state, sports_ws, storage, telegram_ui
from src.net import api

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("esports-bot")


async def daily_loop() -> None:
    while True:
        t = time.time()
        nxt = (t // 86400) * 86400 + settings.DAILY_REPORT_HOUR_UTC * 3600
        if nxt <= t:
            nxt += 86400
        await asyncio.sleep(nxt - t)
        try:
            await telegram_ui.notify(telegram_ui.daily_text())
        except Exception as exc:  # noqa: BLE001
            log.warning("Итог суток не ушёл: %s", exc)


async def main():
    storage.init_db()
    runtime_state.init_from_db()
    backfill.notify = telegram_ui.notify
    live.notify = telegram_ui.notify
    if not settings.TELEGRAM_BOT_TOKEN:
        log.error("TELEGRAM_BOT_TOKEN не задан — работаю без Telegram (только сбор данных)")
        await asyncio.gather(backfill.run_forever(), live.run_forever(), sports_ws.run_forever())
        return
    app = telegram_ui.build_app()
    async with app:
        await app.start()
        await app.updater.start_polling(drop_pending_updates=True)
        try:
            await telegram_ui.notify(telegram_ui.startup_text())
        except Exception as exc:  # noqa: BLE001
            log.warning("Стартовое сообщение не ушло: %s", exc)
        tasks = [asyncio.create_task(j) for j in (backfill.run_forever(), live.run_forever(),
                                                  sports_ws.run_forever(), daily_loop())]
        try:
            await asyncio.gather(*tasks)
        finally:
            for t in tasks:
                t.cancel()
            await api.close()
            await app.updater.stop()
            await app.stop()


if __name__ == "__main__":
    asyncio.run(main())
