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
        
        await parser_main_v2(max_pages=2, production_mode=True)
        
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
    schedule.every().day.at("13:00").do(lambda: asyncio.run(bot_service.send_yesterdays_lots()))
    logger.info("⏰ Запланирована ежедневная отправка лотов за вчерашний день в 12:00 МСК")
    while True:
        schedule.run_pending()
        time.sleep(60)

def schedule_daily_runs_v2():
    schedule.every().day.at("14:00").do(lambda: asyncio.run(daily_production_run_v2()))

    logger.info("⏰ Запланирован ежедневный запуск main_v2 в 13:18 МСК")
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
    # ВАЖНО: Контейнер работает в UTC! Конвертируем время:
    # МСК = UTC + 3 часа, значит для запуска в X:XX МСК ставим (X-3):XX UTC
    # Парсинг: 08:00 UTC = 11:00 МСК (production)
    # Отправка: 08:10 UTC = 11:10 МСК (production)
    
    PARSE_TIME_UTC = "08:00"  # 11:00 МСК - продакшен
    SEND_TIME_UTC = "08:10"   # 11:10 МСК - продакшен
    
    schedule.every().day.at(PARSE_TIME_UTC).do(lambda: asyncio.run(daily_production_run_v2()))
    logger.info(f"⏰ Запланирован ежедневный запуск main_v2 в {PARSE_TIME_UTC} UTC (11:00 МСК)")
    
    schedule.every().day.at(SEND_TIME_UTC).do(lambda: asyncio.run(bot_service.send_yesterdays_lots()))
    logger.info(f"⏰ Запланирована ежедневная отправка лотов за вчерашний день в {SEND_TIME_UTC} UTC (11:10 МСК)")
    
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
        asyncio.run(test_run_v2())
        sys.exit(0)

    bot_token = CONFIG.get('telegram_bot_token')
    bot_service.initialize(bot_token)  
    
    logger.info("⏰ Запуск общего планировщика...")
    schedule_all()

