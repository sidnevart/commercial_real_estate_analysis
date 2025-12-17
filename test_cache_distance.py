#!/usr/bin/env python3
"""
Тестовый скрипт для диагностики и исправления кеша расстояний
"""
import sqlite3
import json
import logging
import psutil

from pathlib import Path
from typing import Dict, Any, List

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class CacheDistanceTester:
    def __init__(self, db_path: str = "data/offers_cache.db"):
        self.db_path = Path(db_path)
        logger.info(f"🔍 Тестирование кеша: {self.db_path}")
    
    def diagnose_table_structure(self):
        """Диагностирует структуру таблицы"""
        logger.info("=" * 60)
        logger.info("📋 ДИАГНОСТИКА СТРУКТУРЫ ТАБЛИЦЫ")
        logger.info("=" * 60)
        
        if not self.db_path.exists():
            logger.error(f"❌ База данных не существует: {self.db_path}")
            return False
        
        try:
            with sqlite3.connect(self.db_path) as conn:
                # Проверяем структуру таблицы
                cursor = conn.execute("PRAGMA table_info(cached_offers)")
                columns = cursor.fetchall()
                
                logger.info("🏗️ Текущая структура таблицы cached_offers:")
                for col in columns:
                    logger.info(f"   {col[1]}: {col[2]} (NOT NULL: {bool(col[3])}, DEFAULT: {col[4]})")
                
                # Проверяем наличие колонки distance_to_lot
                column_names = [col[1] for col in columns]
                has_distance_column = 'distance_to_lot' in column_names
                
                if has_distance_column:
                    logger.info("✅ Колонка distance_to_lot НАЙДЕНА")
                else:
                    logger.error("❌ Колонка distance_to_lot ОТСУТСТВУЕТ")
                
                # Статистика записей
                cursor = conn.execute("SELECT COUNT(*) FROM cached_offers")
                total_records = cursor.fetchone()[0]
                logger.info(f"📊 Всего записей в кеше: {total_records}")
                
                return has_distance_column
                
        except Exception as e:
            logger.error(f"❌ Ошибка диагностики: {e}")
            return False
    
    def add_distance_column(self):
        """Добавляет колонку distance_to_lot если её нет"""
        logger.info("=" * 60)
        logger.info("🔧 ДОБАВЛЕНИЕ КОЛОНКИ distance_to_lot")
        logger.info("=" * 60)
        
        try:
            with sqlite3.connect(self.db_path) as conn:
                # Проверяем, есть ли уже колонка
                cursor = conn.execute("PRAGMA table_info(cached_offers)")
                columns = [row[1] for row in cursor.fetchall()]
                
                if 'distance_to_lot' in columns:
                    logger.info("✅ Колонка distance_to_lot уже существует")
                    return True
                
                # Добавляем колонку
                logger.info("🔧 Добавляем колонку distance_to_lot...")
                conn.execute("ALTER TABLE cached_offers ADD COLUMN distance_to_lot REAL DEFAULT 0.0")
                conn.commit()
                
                # Проверяем результат
                cursor = conn.execute("PRAGMA table_info(cached_offers)")
                new_columns = [row[1] for row in cursor.fetchall()]
                
                if 'distance_to_lot' in new_columns:
                    logger.info("✅ Колонка distance_to_lot успешно добавлена")
                    return True
                else:
                    logger.error("❌ Не удалось добавить колонку distance_to_lot")
                    return False
                    
        except Exception as e:
            logger.error(f"❌ Ошибка добавления колонки: {e}")
            return False
    
    def test_distance_operations(self):
        """Тестирует операции с расстояниями"""
        logger.info("=" * 60)
        logger.info("🧪 ТЕСТИРОВАНИЕ ОПЕРАЦИЙ С РАССТОЯНИЯМИ")
        logger.info("=" * 60)
        
        try:
            with sqlite3.connect(self.db_path) as conn:
                # 1. Показываем примеры данных
                cursor = conn.execute("""
                    SELECT offer_url, offer_data, distance_to_lot 
                    FROM cached_offers 
                    LIMIT 5
                """)
                
                records = cursor.fetchall()
                logger.info(f"📋 Примеры записей в кеше ({len(records)} из 5):")
                
                for i, (url, data_json, distance) in enumerate(records, 1):
                    try:
                        data = json.loads(data_json)
                        offer_id = data.get('id', 'unknown')
                        json_distance = data.get('distance_to_lot', 0.0)
                        
                        logger.info(f"  {i}. ID: {offer_id}")
                        logger.info(f"     URL: {url}")
                        logger.info(f"     Колонка distance_to_lot: {distance}")
                        logger.info(f"     JSON distance_to_lot: {json_distance}")
                        logger.info(f"     Адрес: {data.get('address', 'unknown')[:50]}...")
                        logger.info("")
                        
                    except json.JSONDecodeError:
                        logger.warning(f"  {i}. ❌ Некорректный JSON в записи")
                
                # 2. Тестируем обновление расстояния
                if records:
                    test_data = json.loads(records[0][1])
                    test_offer_id = test_data.get('id')
                    test_distance = 2.45
                    
                    logger.info(f"🔧 Тестируем обновление расстояния для {test_offer_id}...")
                    
                    # Обновляем колонку
                    cursor = conn.execute("""
                        UPDATE cached_offers 
                        SET distance_to_lot = ? 
                        WHERE JSON_EXTRACT(offer_data, '$.id') = ?
                    """, (test_distance, test_offer_id))
                    
                    column_updates = cursor.rowcount
                    logger.info(f"   📊 Обновлено записей в колонке: {column_updates}")
                    
                    # Обновляем JSON
                    cursor = conn.execute("""
                        UPDATE cached_offers 
                        SET offer_data = JSON_SET(offer_data, '$.distance_to_lot', ?)
                        WHERE JSON_EXTRACT(offer_data, '$.id') = ?
                    """, (test_distance, test_offer_id))
                    
                    json_updates = cursor.rowcount
                    logger.info(f"   📊 Обновлено записей в JSON: {json_updates}")
                    
                    conn.commit()
                    
                    # Проверяем результат
                    cursor = conn.execute("""
                        SELECT distance_to_lot, JSON_EXTRACT(offer_data, '$.distance_to_lot')
                        FROM cached_offers 
                        WHERE JSON_EXTRACT(offer_data, '$.id') = ?
                    """, (test_offer_id,))
                    
                    result = cursor.fetchone()
                    if result:
                        new_column_distance, new_json_distance = result
                        logger.info(f"   ✅ Результат обновления:")
                        logger.info(f"     Колонка: {new_column_distance}")
                        logger.info(f"     JSON: {new_json_distance}")
                        
                        if abs(float(new_column_distance) - test_distance) < 0.001:
                            logger.info("   ✅ Обновление колонки успешно")
                        else:
                            logger.error("   ❌ Обновление колонки провалено")
                            
                        if abs(float(new_json_distance) - test_distance) < 0.001:
                            logger.info("   ✅ Обновление JSON успешно")
                        else:
                            logger.error("   ❌ Обновление JSON провалено")
                    else:
                        logger.error("   ❌ Не удалось найти запись после обновления")
                
                # 3. Статистика расстояний
                cursor = conn.execute("""
                    SELECT 
                        COUNT(*) as total,
                        COUNT(CASE WHEN distance_to_lot > 0 THEN 1 END) as with_distance,
                        AVG(distance_to_lot) as avg_distance,
                        MIN(distance_to_lot) as min_distance,
                        MAX(distance_to_lot) as max_distance
                    FROM cached_offers
                """)
                
                stats = cursor.fetchone()
                if stats:
                    total, with_distance, avg_dist, min_dist, max_dist = stats
                    logger.info(f"📊 СТАТИСТИКА РАССТОЯНИЙ:")
                    logger.info(f"   • Всего записей: {total}")
                    logger.info(f"   • С расстоянием > 0: {with_distance}")
                    logger.info(f"   • Без расстояния: {total - with_distance}")
                    logger.info(f"   • Среднее расстояние: {avg_dist:.2f} км" if avg_dist else "   • Среднее расстояние: 0 км")
                    logger.info(f"   • Мин. расстояние: {min_dist:.2f} км" if min_dist else "   • Мин. расстояние: 0 км")
                    logger.info(f"   • Макс. расстояние: {max_dist:.2f} км" if max_dist else "   • Макс. расстояние: 0 км")
                
                return True
                
        except Exception as e:
            logger.error(f"❌ Ошибка тестирования: {e}")
            import traceback
            logger.error(f"Трейсбек: {traceback.format_exc()}")
            return False
    
    def recreate_table_with_distance(self):
        """Пересоздает таблицу с колонкой distance_to_lot"""
        logger.info("=" * 60)
        logger.info("🔄 ПЕРЕСОЗДАНИЕ ТАБЛИЦЫ С КОЛОНКОЙ distance_to_lot")
        logger.info("=" * 60)
        
        try:
            with sqlite3.connect(self.db_path) as conn:
                # 1. Сохраняем данные
                logger.info("💾 Сохраняем старые данные...")
                conn.execute("""
                    CREATE TABLE cached_offers_backup AS 
                    SELECT * FROM cached_offers
                """)
                
                # 2. Удаляем старую таблицу
                logger.info("🗑️ Удаляем старую таблицу...")
                conn.execute("DROP TABLE cached_offers")
                
                # 3. Создаем новую таблицу
                logger.info("🏗️ Создаем новую таблицу с колонкой distance_to_lot...")
                conn.execute("""
                    CREATE TABLE cached_offers (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        search_key TEXT NOT NULL,
                        offer_url TEXT NOT NULL,
                        offer_data TEXT NOT NULL,
                        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                        expires_at TIMESTAMP,
                        distance_to_lot REAL DEFAULT 0.0,
                        UNIQUE(search_key, offer_url)
                    )
                """)
                
                # 4. Восстанавливаем данные
                logger.info("📥 Восстанавливаем данные...")
                conn.execute("""
                    INSERT INTO cached_offers (search_key, offer_url, offer_data, created_at, expires_at, distance_to_lot)
                    SELECT search_key, offer_url, offer_data, created_at, expires_at, 0.0
                    FROM cached_offers_backup
                """)
                
                # 5. Создаем индексы
                logger.info("🔗 Создаем индексы...")
                conn.execute("CREATE INDEX IF NOT EXISTS idx_search_key ON cached_offers(search_key)")
                conn.execute("CREATE INDEX IF NOT EXISTS idx_expires_at ON cached_offers(expires_at)")
                conn.execute("CREATE INDEX IF NOT EXISTS idx_offer_url ON cached_offers(offer_url)")
                
                # 6. Удаляем backup
                logger.info("🗑️ Удаляем backup...")
                conn.execute("DROP TABLE cached_offers_backup")
                
                conn.commit()
                
                # 7. Проверяем результат
                cursor = conn.execute("PRAGMA table_info(cached_offers)")
                columns = [row[1] for row in cursor.fetchall()]
                
                if 'distance_to_lot' in columns:
                    cursor = conn.execute("SELECT COUNT(*) FROM cached_offers")
                    count = cursor.fetchone()[0]
                    logger.info(f"✅ Таблица успешно пересоздана с {count} записями")
                    return True
                else:
                    logger.error("❌ Колонка distance_to_lot не найдена после пересоздания")
                    return False
                    
        except Exception as e:
            logger.error(f"❌ Ошибка пересоздания таблицы: {e}")
            import traceback
            logger.error(f"Трейсбек: {traceback.format_exc()}")
            return False
    
    def run_full_test(self):
        """Запускает полный тест"""
        logger.info("🚀 ЗАПУСК ПОЛНОГО ТЕСТА КЕША РАССТОЯНИЙ")
        logger.info("=" * 80)
        
        # 1. Диагностика
        has_distance_column = self.diagnose_table_structure()
        
        # 2. Добавляем колонку если нужно
        if not has_distance_column:
            logger.info("\n🔧 Колонка distance_to_lot отсутствует, добавляем...")
            success = self.add_distance_column()
            
            if not success:
                logger.info("\n🔄 Попытка добавления провалена, пересоздаем таблицу...")
                success = self.recreate_table_with_distance()
                
                if not success:
                    logger.error("❌ Не удалось исправить структуру таблицы")
                    return False
        
        # 3. Тестируем операции
        logger.info("\n🧪 Тестируем операции с расстояниями...")
        success = self.test_distance_operations()
        
        if success:
            logger.info("\n✅ ВСЕ ТЕСТЫ ПРОЙДЕНЫ УСПЕШНО!")
            logger.info("🎯 Кеш готов к использованию с расстояниями")
        else:
            logger.error("\n❌ ТЕСТЫ ПРОВАЛЕНЫ")
            
        return success

def main():
    """Основная функция"""
    import sys
    
    tester = CacheDistanceTester()
    
    if len(sys.argv) > 1:
        command = sys.argv[1]
        
        if command == "diagnose":
            tester.diagnose_table_structure()
        elif command == "add-column":
            tester.add_distance_column()
        elif command == "recreate":
            tester.recreate_table_with_distance()
        elif command == "test":
            tester.test_distance_operations()
        else:
            print("Доступные команды: diagnose, add-column, recreate, test")
    else:
        # Полный тест
        tester.run_full_test()

if __name__ == "__main__":
    main()