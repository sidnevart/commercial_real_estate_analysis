# ОБНОВЛЯЕМ test_driver_stability.py:

"""
Тестирование стабильности драйверов
"""
import logging
import time
import undetected_chromedriver as uc
from parser.driver_pool import driver_pool
from parser.cian_parser_v2 import CianParserV2

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def test_driver_pool_final():
    """Финальный тест улучшенного пула"""
    logger.info("🧪 ФИНАЛЬНЫЙ ТЕСТ УЛУЧШЕННОГО ПУЛА...")
    
    # Тест 1: Инициализация
    logger.info("🔧 Тест 1: Инициализация пула...")
    driver_pool.initialize_pool()
    stats = driver_pool.get_stats()
    logger.info(f"📊 Статистика: {stats}")
    
    # Тест 2: Получение драйвера несколько раз
    logger.info("🔧 Тест 2: Множественное получение драйверов...")
    for i in range(3):
        driver = driver_pool.get_driver()
        if driver:
            logger.info(f"✅ Попытка {i+1}: драйвер получен #{driver._pool_id}")
            
            # Быстрый тест
            try:
                driver.get("https://httpbin.org/user-agent")
                time.sleep(1)
                logger.info(f"✅ Попытка {i+1}: драйвер работает")
            except Exception as e:
                logger.warning(f"⚠️ Попытка {i+1}: драйвер не работает: {e}")
            
            # Возвращаем драйвер
            driver_pool.return_driver(driver)
            time.sleep(1)
        else:
            logger.error(f"❌ Попытка {i+1}: не удалось получить драйвер")
    
    # Тест 3: Финальная проверка
    health = driver_pool.health_check()
    logger.info(f"💊 Финальное здоровье пула: {'✅ Здоров' if health else '❌ Нездоров'}")
    
    # Очистка
    driver_pool.close_all()
    logger.info("🎉 ФИНАЛЬНЫЙ ТЕСТ ЗАВЕРШЕН")

if __name__ == "__main__":
    test_driver_pool_final()