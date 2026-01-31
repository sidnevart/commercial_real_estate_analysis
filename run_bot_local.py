#!/usr/bin/env python3
"""
Локальный запуск бота для разработки и тестирования.

Режим работы:
- Использует ТЕСТОВЫЙ токен бота
- Все уведомления идут В ЛИЧНЫЙ ЧАТ с ботом (не в группу!)
- Парсер и планировщик отключены

Использование:
    python run_bot_local.py
"""
import os
import sys

# Устанавливаем флаги ДО импорта других модулей
os.environ['LOCAL_MODE'] = 'true'
os.environ['PARSER_ENABLED'] = 'false'
os.environ['SCHEDULER_ENABLED'] = 'false'
os.environ['PRIVATE_CHAT_MODE'] = 'true'  # Тестирование в личном чате
os.environ['TEST_MODE'] = 'true'  # Использовать тестовый токен

# Добавляем корневую директорию в path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import asyncio
import logging

from bot.bot_service import bot_service
from core.config import CONFIG
from core.feature_flags import feature_flags

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s"
)
logger = logging.getLogger(__name__)


async def main():
    """Запуск Telegram бота в локальном режиме"""
    
    logger.info("=" * 50)
    logger.info("🧪 РЕЖИМ ЛОКАЛЬНОГО ТЕСТИРОВАНИЯ")
    logger.info("=" * 50)
    logger.info("")
    logger.info("📌 Особенности режима:")
    logger.info("   • Используется ТЕСТОВЫЙ бот")
    logger.info("   • Уведомления идут в ЛИЧНЫЙ ЧАТ")
    logger.info("   • Парсер и планировщик ОТКЛЮЧЕНЫ")
    logger.info("")
    
    # Показываем состояние флагов
    logger.info(f"📊 Feature Flags:")
    for flag, value in feature_flags.get_all().items():
        status = "✅" if value else "❌"
        logger.info(f"   {status} {flag}: {value}")
    
    # Выбираем токен (тестовый или production)
    if feature_flags.test_mode:
        bot_token = CONFIG.get('test_bot_token')
        logger.info(f"🔑 Используется ТЕСТОВЫЙ токен")
    else:
        bot_token = CONFIG.get('telegram_bot_token')
        logger.info(f"🔑 Используется PRODUCTION токен")
    
    if not bot_token:
        logger.error("❌ Telegram bot token не найден!")
        logger.info("Добавьте токен в config.yaml:")
        logger.info("   test_bot_token: your_test_token")
        return
    
    logger.info(f"✅ Токен бота найден: {bot_token[:20]}...")
    logger.info(f"🤖 Запускаем бота...")
    logger.info("")
    
    try:
        # Инициализируем бота
        bot_service.initialize(bot_token)
        
        if not bot_service.is_enabled():
            logger.error("❌ Не удалось инициализировать бота")
            return
        
        # Запускаем polling (без планировщика!)
        bot_task = await bot_service.start_bot_polling()
        
        if bot_task:
            logger.info("🟢 Бот запущен!")
            logger.info("")
            logger.info("💡 Как тестировать:")
            logger.info("   1. Откройте Telegram")
            logger.info("   2. Найдите тестового бота")
            logger.info("   3. Отправьте /start")
            logger.info("")
            logger.info("📋 Доступные команды:")
            logger.info("   /start, /help, /market, /evaluate, /admin")
            logger.info("")
            logger.info("⏹️  Нажмите Ctrl+C для остановки...")
            await bot_task
        else:
            logger.error("❌ Не удалось запустить polling")
        
    except KeyboardInterrupt:
        logger.info("🛑 Получен сигнал остановки")
    except Exception as e:
        logger.error(f"❌ Ошибка: {e}")
        import traceback
        traceback.print_exc()
    finally:
        await bot_service.stop()
        logger.info("👋 Бот остановлен")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
