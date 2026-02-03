import asyncio
import logging
import schedule
import time
import sys
import os
from datetime import datetime
import pytz
from bot.bot_service import bot_service
from core.config import CONFIG

current_dir = os.path.dirname(os.path.abspath(__file__))
project_root = os.path.dirname(current_dir)  
sys.path.insert(0, project_root)

os.chdir(project_root)

from parser.main_v2 import main_v2 as parser_main_v2
from core.deduplication_db import dedup_db

MOSCOW_TZ = pytz.timezone('Europe/Moscow')

# Глобальный event loop для scheduler
_loop = None

def get_or_create_event_loop():
    """Получаем или создаем event loop (один на всё время работы scheduler)"""
    global _loop
    try:
        loop = asyncio.get_running_loop()
        return loop
    except RuntimeError:
        pass
    
    if _loop is None or _loop.is_closed():
        _loop = asyncio.new_event_loop()
        asyncio.set_event_loop(_loop)
    return _loop

def run_async(coro):
    """Запускаем async функцию в общем event loop (не закрывая его)"""
    loop = get_or_create_event_loop()
    return loop.run_until_complete(coro)

os.makedirs("logs", exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s: %(message)s",
    handlers=[
        logging.FileHandler("logs/scheduler_v2.log"),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

async def daily_production_run_v2():
    moscow_time = datetime.now(MOSCOW_TZ)
    logger.info(f"🚀 DAILY PRODUCTION RUN V2 - {moscow_time.strftime('%Y-%m-%d %H:%M:%S')} МСК")
    logger.info("🔧 Используем main_v2 с CianParserV2")
    
    try:
        stats_before = dedup_db.get_stats()
        logger.info(f"📊 Статистика до запуска: {stats_before}")
        
        await parser_main_v2(max_pages=20, production_mode=True)
        
        stats_after = dedup_db.get_stats()
        logger.info(f"📊 Статистика после запуска: {stats_after}")
        
        new_lots = stats_after.get('total_lots', 0) - stats_before.get('total_lots', 0)
        new_offers = stats_after.get('total_offers', 0) - stats_before.get('total_offers', 0)
        
        logger.info(f"✅ PRODUCTION RUN V2 ЗАВЕРШЕН: новых лотов +{new_lots}, новых предложений +{new_offers}")
        logger.info("🎉 Использован улучшенный main_v2 с CianParserV2")
        
    except Exception as e:
        logger.error(f"❌ ОШИБКА В PRODUCTION RUN V2: {e}")
        import traceback
        logger.error(f"Трейсбек: {traceback.format_exc()}")

def schedule_bot_daily_send():
    schedule.every().day.at("13:00").do(lambda: run_async(bot_service.send_yesterdays_lots()))
    logger.info("⏰ Запланирована ежедневная отправка лотов за вчерашний день в 13:00 МСК")
    while True:
        schedule.run_pending()
        time.sleep(60)

def schedule_daily_runs_v2():
    schedule.every().day.at("14:00").do(lambda: run_async(daily_production_run_v2()))

    logger.info("⏰ Запланирован ежедневный запуск main_v2 в 14:00 МСК")
    logger.info("🔧 Будет использоваться CianParserV2 для максимальной эффективности")
    
    moscow_time = datetime.now(MOSCOW_TZ)
    logger.info(f"🕐 Текущее время МСК: {moscow_time.strftime('%Y-%m-%d %H:%M:%S')}")
    
    while True:
        try:
            schedule.run_pending()
            time.sleep(60) 
        except KeyboardInterrupt:
            logger.info("⏹️ Планировщик остановлен пользователем")
            break
        except Exception as e:
            logger.error(f"❌ Ошибка в цикле планировщика: {e}")
            time.sleep(300)  


def schedule_all():
    # ВАЖНО: Сервер работает в Europe/Moscow timezone!
    # Указываем время напрямую по МСК
    # Парсинг: 04:00 МСК (production)
    # Отправка: 12:00 МСК (production) - после завершения парсинга
    
    PARSE_TIME_MSK = "04:00"  # Парсинг в 04:00 МСК (production)
    SEND_TIME_MSK = "12:00"   # Отправка в 12:00 МСК (production)
    
    schedule.every().day.at(PARSE_TIME_MSK).do(lambda: run_async(daily_production_run_v2()))
    logger.info(f"⏰ Запланирован ежедневный запуск main_v2 в {PARSE_TIME_MSK} МСК")
    
    schedule.every().day.at(SEND_TIME_MSK).do(lambda: run_async(bot_service.send_todays_lots()))
    logger.info(f"⏰ Запланирована ежедневная отправка лотов за сегодня в {SEND_TIME_MSK} МСК")
    
    while True:
        try:
            schedule.run_pending()
            time.sleep(60)
        except KeyboardInterrupt:
            logger.info("⏹️ Планировщик остановлен пользователем")
            break
        except Exception as e:
            logger.error(f"❌ Ошибка в цикле планировщика: {e}")
            time.sleep(300)

async def test_run_v2():
    logger.info("🧪 ТЕСТОВЫЙ ЗАПУСК main_v2")
    try:
        await parser_main_v2(max_pages=2, production_mode=False)
        logger.info("✅ Тестовый запуск успешен")
        return True
    except Exception as e:
        logger.error(f"❌ Ошибка тестового запуска: {e}")
        return False

if __name__ == "__main__":
    logger.info("🚀 ЗАПУСК PRODUCTION ПЛАНИРОВЩИКА V2")
    logger.info("🔧 Используется main_v2 с CianParserV2")
    logger.info(f"📁 Рабочая директория: {os.getcwd()}")
    logger.info(f"🐍 Python path: {sys.path[:2]}")
    
    try:
        logger.info("🧪 Тестируем импорт parser.main_v2...")
        from parser.main_v2 import main_v2 as test_import
        logger.info("✅ Импорт parser.main_v2 успешен")
        
        logger.info("🧪 Тестируем импорт CianParserV2...")
        from parser.cian_parser_v2 import CianParserV2
        logger.info("✅ Импорт CianParserV2 успешен")
        
        logger.info("🧪 Тестируем импорт deduplication_db...")
        from core.deduplication_db import dedup_db as test_db
        logger.info("✅ Импорт deduplication_db успешен")
        
    except Exception as e:
        logger.error(f"❌ Ошибка тестирования импортов: {e}")
        sys.exit(1)
    
    if "--test" in sys.argv:
        logger.info("🧪 Запуск в тестовом режиме")
        run_async(test_run_v2())
        sys.exit(0)

    bot_token = CONFIG.get('telegram_bot_token')
    bot_service.initialize(bot_token)  
    
    logger.info("⏰ Запуск общего планировщика...")
    schedule_all()

