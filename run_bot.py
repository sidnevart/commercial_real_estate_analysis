#!/usr/bin/env python3
"""
Точка входа для запуска Telegram бота

Production режим: бот + планировщик парсинга
Для локальной разработки используйте: python run_bot_local.py
"""
import asyncio
import logging
import sys
import os

# Добавляем корневую директорию в path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from bot.bot_service import bot_service
from core.config import CONFIG
from core.feature_flags import feature_flags

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s"
)
logger = logging.getLogger(__name__)

async def main():
    """Запуск Telegram бота"""
    
    # Показываем режим работы
    logger.info("=" * 50)
    if feature_flags.local_mode:
        logger.info("🏠 РЕЖИМ: Локальная разработка")
    else:
        logger.info("🚀 РЕЖИМ: Production")
    logger.info("=" * 50)
    
    # Логируем состояние флагов
    logger.info("📊 Feature Flags:")
    logger.info(f"   Parser: {'✅' if feature_flags.parser_enabled else '❌'}")
    logger.info(f"   Scheduler: {'✅' if feature_flags.scheduler_enabled else '❌'}")
    logger.info(f"   GPT: {'✅' if feature_flags.gpt_enabled else '❌'}")
    
    # Проверяем наличие токена
    bot_token = CONFIG.get('telegram_bot_token')
    if not bot_token:
        logger.error("❌ Telegram bot token не найден в конфигурации!")
        logger.info("Добавьте токен в config.yaml:")
        logger.info("telegram_bot_token: 'YOUR_BOT_TOKEN_FROM_BOTFATHER'")
        return
    
    logger.info("✅ Токен бота найден в конфигурации")
    logger.info("🤖 Запуск Telegram бота для анализа недвижимости...")
    
    # Фоновый надзиратель за планировщиком (scheduler)
    async def _scheduler_supervisor():
        backoff = 5
        max_backoff = 60
        while True:
            try:
                logger.info("⏰ Запускаем планировщик (scheduler_v2) как подпроцесс")
                proc = await asyncio.create_subprocess_exec(
                    sys.executable,
                    "-m",
                    "parser.scheduler_v2",
                )
                rc = await proc.wait()
                logger.warning(f"⚠️ Планировщик завершился с кодом {rc}. Перезапуск через {backoff}s")
            except asyncio.CancelledError:
                # Попытка мягко завершить подпроцесс при остановке
                try:
                    if 'proc' in locals() and proc and proc.returncode is None:
                        proc.terminate()
                        try:
                            await asyncio.wait_for(proc.wait(), timeout=10)
                        except asyncio.TimeoutError:
                            proc.kill()
                except Exception:
                    pass
                raise
            except Exception as e:
                logger.error(f"❌ Ошибка в надзирателе планировщика: {e}")
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, max_backoff)

    try:
        # Инициализируем бота
        bot_service.initialize(bot_token)
        
        if not bot_service.is_enabled():
            logger.error("❌ Не удалось инициализировать бота")
            return
        
        scheduler_task = None
        
        # Планировщик запускается как подпроцесс, если включён scheduler_enabled.
        # Гейт парсинга (parser_enabled) проверяется внутри планировщика каждый запуск
        # и может переключаться из бота командами /parse_start|/parse_stop без рестарта.
        if feature_flags.scheduler_enabled:
            scheduler_task = asyncio.create_task(_scheduler_supervisor())
            logger.info("⏰ Планировщик запущен в фоне")
        else:
            logger.info("⏸️ Планировщик отключён (scheduler_enabled=False)")

        # Запускаем polling
        bot_task = await bot_service.start_bot_polling()
        
        if bot_task:
            logger.info("🟢 Бот запущен и работает. Нажмите Ctrl+C для остановки...")
            await bot_task  # Ждем завершения задачи бота
        else:
            logger.error("❌ Не удалось запустить polling")
        
    except KeyboardInterrupt:
        logger.info("🛑 Получен сигнал остановки")
    except Exception as e:
        logger.error(f"❌ Ошибка при запуске бота: {e}")
    finally:
        # Останавливаем планировщик
        pending = []
        for task in asyncio.all_tasks():
            if task is not asyncio.current_task() and task.get_coro().__name__ == '_scheduler_supervisor':
                pending.append(task)
        for t in pending:
            t.cancel()
            try:
                await t
            except Exception:
                pass
        # Остановка бота
        await bot_service.stop()
        logger.info("✅ Бот остановлен")

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n✅ Бот остановлен пользователем")
    except Exception as e:
        print(f"❌ Критическая ошибка: {e}")
        sys.exit(1)