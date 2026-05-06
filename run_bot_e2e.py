#!/usr/bin/env python3
"""
Запуск бота для E2E-тестирования с парсером + трассировкой.

Отличие от run_bot_local.py:
  - PARSER_ENABLED=true  — live-поиск на CIAN включён
  - SHOW_SEARCH_TRACE=true — спойлер с трассировкой в ответах
  - CIAN_HEADLESS=true   — Chrome в headless-режиме (как на сервере)
  - PRIVATE_CHAT_MODE=true — личный чат (не группа)
  - LOCAL_MODE=true       — без scheduler/torgi

Использование:
    python run_bot_e2e.py

    # Затем в другом терминале:
    python scripts/test_purshevo.py
"""
import os
import sys

# ── Устанавливаем флаги ДО любых импортов ───────────────────────────────────
os.environ['LOCAL_MODE'] = 'true'
os.environ['SCHEDULER_ENABLED'] = 'false'
os.environ['PRIVATE_CHAT_MODE'] = 'true'
os.environ['TEST_MODE'] = 'true'          # продакшн-токен, но личный чат

# E2E-специфичные:
os.environ['PARSER_ENABLED'] = 'true'     # ← включаем парсер
os.environ['SHOW_SEARCH_TRACE'] = 'true'  # ← трассировка в спойлере
os.environ['CIAN_HEADLESS'] = 'true'      # ← Chrome headless (как на сервере)

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import asyncio
import logging

from bot.bot_service import bot_service
from core.config import CONFIG
from core.feature_flags import feature_flags

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("run_bot_e2e")


async def main():
    logger.info("=" * 60)
    logger.info("🧪  E2E-режим: парсер + трассировка + headless Chrome")
    logger.info("=" * 60)
    logger.info("")
    logger.info("⚙️  Активные настройки:")
    logger.info("   PARSER_ENABLED   = %s", os.environ.get("PARSER_ENABLED"))
    logger.info("   SHOW_SEARCH_TRACE= %s", os.environ.get("SHOW_SEARCH_TRACE"))
    logger.info("   CIAN_HEADLESS    = %s", os.environ.get("CIAN_HEADLESS"))
    logger.info("")

    flags = feature_flags.get_all()
    logger.info("📊  Feature Flags:")
    for k, v in sorted(flags.items()):
        status = "✅" if v else "❌"
        logger.info("   %s %s = %s", status, k, v)
    logger.info("")

    bot_token = CONFIG.get("telegram_bot_token") or CONFIG.get("test_bot_token")
    if not bot_token:
        logger.error("❌  Telegram bot token не найден в config.yaml / .env")
        return

    logger.info("🔑  Токен: %s...", bot_token[:20])
    logger.info("🤖  Запускаем бота...")
    logger.info("")

    bot_service.initialize(bot_token)
    if not bot_service.is_enabled():
        logger.error("❌  Не удалось инициализировать бота")
        return

    bot_task = await bot_service.start_bot_polling()
    if not bot_task:
        logger.error("❌  Не удалось запустить polling")
        return

    logger.info("🟢  Бот запущен и ждёт команд!")
    logger.info("")
    logger.info("💡  Для теста выполните в другом терминале:")
    logger.info("   python scripts/test_purshevo.py")
    logger.info("")
    logger.info("⏹️   Ctrl+C для остановки")

    try:
        await bot_task
    except KeyboardInterrupt:
        pass
    finally:
        await bot_service.stop()
        logger.info("👋  Бот остановлен")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
