import asyncio
import logging
import schedule
import time
import sys
import os
from datetime import datetime
import pytz

# ИСПРАВЛЕНО: Добавляем корневую папку в PYTHONPATH
current_dir = os.path.dirname(os.path.abspath(__file__))
project_root = os.path.dirname(current_dir)  # Поднимаемся на уровень выше
sys.path.insert(0, project_root)

# ИСПРАВЛЕНО: Меняем рабочую директорию на корень проекта
os.chdir(project_root)

# ИСПРАВЛЕНО: Импорты теперь будут работать как при python3 -m parser.main
from parser.main import main as parser_main
from core.deduplication_db import dedup_db

# Московская временная зона
MOSCOW_TZ = pytz.timezone('Europe/Moscow')

# Создаем папку logs если её нет
os.makedirs("logs", exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s: %(message)s",
    handlers=[
        logging.FileHandler("logs/scheduler.log"),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

async def daily_production_run():
    """Ежедневный запуск в production режиме"""
    moscow_time = datetime.now(MOSCOW_TZ)
    logger.info(f"🚀 DAILY PRODUCTION RUN - {moscow_time.strftime('%Y-%m-%d %H:%M:%S')} МСК")
    
    try:
        # Статистика до запуска
        stats_before = dedup_db.get_stats()
        logger.info(f"📊 Статистика до запуска: {stats_before}")
        
        # ИСПРАВЛЕНО: 20 страниц в production режиме
        await parser_main(max_pages=20, production_mode=True)
        
        # Статистика после запуска  
        stats_after = dedup_db.get_stats()
        logger.info(f"📊 Статистика после запуска: {stats_after}")
        
        # Подсчитываем новые записи
        new_lots = stats_after.get('total_lots', 0) - stats_before.get('total_lots', 0)
        new_offers = stats_after.get('total_offers', 0) - stats_before.get('total_offers', 0)
        
        logger.info(f"✅ PRODUCTION RUN ЗАВЕРШЕН: новых лотов +{new_lots}, новых предложений +{new_offers}")
        
    except Exception as e:
        logger.error(f"❌ ОШИБКА В PRODUCTION RUN: {e}")
        import traceback
        logger.error(f"Трейсбек: {traceback.format_exc()}")

def schedule_daily_runs():
    """Настройка ежедневного расписания"""
    # ИСПРАВЛЕНО: Время на 12:45 как просил
    schedule.every().day.at("19:00").do(lambda: asyncio.run(daily_production_run()))
    
    logger.info("⏰ Запланирован ежедневный запуск в 23:35 МСК")
    
    # Показываем текущее время для проверки
    moscow_time = datetime.now(MOSCOW_TZ)
    logger.info(f"🕐 Текущее время МСК: {moscow_time.strftime('%Y-%m-%d %H:%M:%S')}")
    
    while True:
        schedule.run_pending()
        time.sleep(60)  # Проверяем каждую минуту

if __name__ == "__main__":
    logger.info("🚀 ЗАПУСК PRODUCTION ПЛАНИРОВЩИКА")
    logger.info(f"📁 Рабочая директория: {os.getcwd()}")
    logger.info(f"🐍 Python path: {sys.path[:2]}")
    
    # Тестируем импорты
    try:
        logger.info("🧪 Тестируем импорт parser.main...")
        from parser.main import main as test_import
        logger.info("✅ Импорт parser.main успешен")
        
        logger.info("🧪 Тестируем импорт deduplication_db...")
        from core.deduplication_db import dedup_db as test_db
        logger.info("✅ Импорт deduplication_db успешен")
        
    except Exception as e:
        logger.error(f"❌ Ошибка тестирования импортов: {e}")
        sys.exit(1)
    
    schedule_daily_runs()