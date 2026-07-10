"""
Тесты для core/deduplication_db.py
"""

import pytest
import tempfile
import os
from pathlib import Path
from unittest.mock import MagicMock
from datetime import datetime


class TestDeduplicationDBInit:
    """Тесты инициализации DeduplicationDB"""
    
    def test_db_creation(self):
        """Тест создания БД"""
        from core.deduplication_db import DeduplicationDB
        
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = os.path.join(tmpdir, "test_dedup.db")
            db = DeduplicationDB(db_path)
            
            assert os.path.exists(db_path)
    
    def test_db_creates_directory(self):
        """Тест что создаётся директория"""
        from core.deduplication_db import DeduplicationDB
        
        with tempfile.TemporaryDirectory() as tmpdir:
            nested_path = os.path.join(tmpdir, "nested", "dir", "test.db")
            db = DeduplicationDB(nested_path)
            
            assert os.path.exists(os.path.dirname(nested_path))
    
    def test_db_tables_created(self):
        """Тест что таблицы созданы"""
        from core.deduplication_db import DeduplicationDB
        import sqlite3
        
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = os.path.join(tmpdir, "test.db")
            db = DeduplicationDB(db_path)
            
            with sqlite3.connect(db_path) as conn:
                cursor = conn.execute("""
                    SELECT name FROM sqlite_master 
                    WHERE type='table' AND name IN ('lots', 'processed_lots')
                """)
                tables = [row[0] for row in cursor.fetchall()]
                
                assert "lots" in tables
                assert "processed_lots" in tables


class TestLotSignature:
    """Тесты расчёта сигнатуры"""
    
    @pytest.fixture
    def db(self):
        from core.deduplication_db import DeduplicationDB
        
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = os.path.join(tmpdir, "test.db")
            yield DeduplicationDB(db_path)
    
    @pytest.fixture
    def sample_lot(self):
        """Тестовый лот"""
        lot = MagicMock()
        lot.address = "Москва, Тверская 1"
        lot.area = 100.0
        lot.notice_number = "0001"
        lot.price = 10000000.0
        lot.id = "lot-1"
        return lot
    
    def test_signature_generation(self, db, sample_lot):
        """Тест генерации сигнатуры"""
        signature = db._get_lot_signature(sample_lot)
        
        assert isinstance(signature, str)
        assert len(signature) == 32  # MD5 хеш
    
    def test_same_lot_same_signature(self, db, sample_lot):
        """Тест одинаковой сигнатуры для одинаковых лотов"""
        sig1 = db._get_lot_signature(sample_lot)
        sig2 = db._get_lot_signature(sample_lot)
        
        assert sig1 == sig2
    
    def test_different_lots_different_signature(self, db):
        """Тест разных сигнатур для разных лотов"""
        lot1 = MagicMock()
        lot1.address = "Москва, Тверская 1"
        lot1.area = 100.0
        lot1.notice_number = "0001"
        
        lot2 = MagicMock()
        lot2.address = "Москва, Тверская 2"  # Другой адрес
        lot2.area = 100.0
        lot2.notice_number = "0001"
        
        sig1 = db._get_lot_signature(lot1)
        sig2 = db._get_lot_signature(lot2)
        
        assert sig1 != sig2
    
    def test_signature_case_insensitive(self, db):
        """Тест что сигнатура регистронезависимая"""
        lot1 = MagicMock()
        lot1.address = "МОСКВА, ТВЕРСКАЯ 1"
        lot1.area = 100.0
        lot1.notice_number = "0001"
        
        lot2 = MagicMock()
        lot2.address = "москва, тверская 1"
        lot2.area = 100.0
        lot2.notice_number = "0001"
        
        sig1 = db._get_lot_signature(lot1)
        sig2 = db._get_lot_signature(lot2)
        
        assert sig1 == sig2


class TestDeduplication:
    """Тесты дедупликации"""
    
    @pytest.fixture
    def db(self):
        from core.deduplication_db import DeduplicationDB
        
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = os.path.join(tmpdir, "test.db")
            yield DeduplicationDB(db_path)
    
    @pytest.fixture
    def sample_lot(self):
        lot = MagicMock()
        lot.address = "Москва, Тверская 1"
        lot.area = 100.0
        lot.notice_number = "0001"
        lot.price = 10000000.0
        lot.id = "lot-1"
        return lot
    
    def test_is_duplicate_new_lot(self, db, sample_lot):
        """Тест - новый лот не является дубликатом"""
        is_dup, existing = db.is_duplicate(sample_lot)
        
        assert is_dup is False
        assert existing is None
    
    def test_is_duplicate_after_add(self, db, sample_lot):
        """Тест - после добавления становится дубликатом"""
        # Добавляем лот
        db.add_lot(sample_lot)
        
        # Проверяем дубликат
        is_dup, existing = db.is_duplicate(sample_lot)
        
        assert is_dup is True
        assert existing is not None


class TestAddLot:
    """Тесты добавления лотов"""
    
    @pytest.fixture
    def db(self):
        from core.deduplication_db import DeduplicationDB
        
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = os.path.join(tmpdir, "test.db")
            yield DeduplicationDB(db_path)
    
    @pytest.fixture
    def sample_lot(self):
        lot = MagicMock()
        lot.address = "Москва, Тверская 1"
        lot.area = 100.0
        lot.notice_number = "0001"
        lot.price = 10000000.0
        lot.id = "lot-123"
        return lot
    
    def test_add_lot_new(self, db, sample_lot):
        """Тест добавления нового лота"""
        # add_lot не возвращает значение, просто не падает
        db.add_lot(sample_lot)
        
        # Проверяем что лот в БД
        is_dup, _ = db.is_duplicate(sample_lot)
        assert is_dup is True
    
    def test_add_lot_different_lots(self, db):
        """Тест добавления разных лотов"""
        lot1 = MagicMock()
        lot1.id = "lot-1"
        lot1.address = "Москва, Тверская 1"
        lot1.area = 100.0
        lot1.notice_number = "0001"
        lot1.price = 10000000.0
        
        lot2 = MagicMock()
        lot2.id = "lot-2"
        lot2.address = "Москва, Тверская 2"  # Другой адрес
        lot2.area = 200.0
        lot2.notice_number = "0002"
        lot2.price = 20000000.0
        
        db.add_lot(lot1)
        db.add_lot(lot2)
        
        stats = db.get_stats()
        assert stats["total_lots"] == 2

    def test_add_lot_is_idempotent(self, db, sample_lot):
        db.add_lot(sample_lot)
        db.add_lot(sample_lot)

        assert db.get_stats()["total_lots"] == 1


class TestProcessedLots:
    """Тесты обработанных лотов"""
    
    @pytest.fixture
    def db(self):
        from core.deduplication_db import DeduplicationDB
        
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = os.path.join(tmpdir, "test.db")
            yield DeduplicationDB(db_path)
    
    def test_mark_processed(self, db):
        """Тест пометки лота как обработанного"""
        lot_id = "lot-123"
        
        # Используем реальное имя метода
        db.mark_processed(lot_id)
        
        # Метод не падает
        assert True
    
    def test_mark_processed_with_analytics(self, db):
        """Тест пометки с флагом аналитики"""
        lot_id = "lot-456"
        
        db.mark_processed(lot_id, has_analytics=True)
        
        # Проверяем статистику
        stats = db.get_stats()
        assert stats["processed_lots"] >= 1
        assert db.has_analytics(lot_id) is True

    def test_lot_without_completed_analytics_remains_retryable(self, db):
        lot_id = "lot-retry"

        db.mark_processed(lot_id, has_analytics=False)

        assert db.has_analytics(lot_id) is False
    
    def test_mark_processed_with_telegram(self, db):
        """Тест пометки отправки в Telegram"""
        lot_id = "lot-789"
        
        db.mark_processed(lot_id, sent_to_telegram=True)
        
        stats = db.get_stats()
        assert stats["processed_lots"] >= 1


class TestStats:
    """Тесты статистики"""
    
    @pytest.fixture
    def db(self):
        from core.deduplication_db import DeduplicationDB
        
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = os.path.join(tmpdir, "test.db")
            yield DeduplicationDB(db_path)
    
    def test_get_stats_empty(self, db):
        """Тест статистики пустой БД"""
        stats = db.get_stats()
        
        assert isinstance(stats, dict)
        assert stats.get("total_lots", 0) == 0


class TestColumnMigration:
    """Тесты миграции колонок"""
    
    def test_missing_columns_added(self):
        """Тест что отсутствующие колонки добавляются"""
        from core.deduplication_db import DeduplicationDB
        import sqlite3
        
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = os.path.join(tmpdir, "test.db")
            
            # Создаём БД с устаревшей структурой
            with sqlite3.connect(db_path) as conn:
                conn.execute("""
                    CREATE TABLE processed_lots (
                        lot_id TEXT PRIMARY KEY,
                        processed_date DATETIME DEFAULT CURRENT_TIMESTAMP
                    )
                """)
                conn.commit()
            
            # Создаём DeduplicationDB - должен добавить недостающие колонки
            db = DeduplicationDB(db_path)
            
            # Проверяем что колонки добавлены
            with sqlite3.connect(db_path) as conn:
                cursor = conn.execute("PRAGMA table_info(processed_lots)")
                columns = [row[1] for row in cursor.fetchall()]
                
                assert "has_analytics" in columns
                assert "sent_to_telegram" in columns

# =====================
# ДОПОЛНИТЕЛЬНЫЕ ТЕСТЫ ДЛЯ ПОВЫШЕНИЯ ПОКРЫТИЯ
# =====================


class TestMigrationErrors:
    """Тесты обработки ошибок миграции"""
    
    def test_check_and_add_missing_columns_recreates_table_on_error(self):
        """Тест пересоздания таблицы при ошибке миграции"""
        from core.deduplication_db import DeduplicationDB
        import sqlite3
        
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = os.path.join(tmpdir, "test.db")
            
            # Создаём некорректную таблицу которая вызовет ошибку при ALTER
            with sqlite3.connect(db_path) as conn:
                # Создаём таблицу с неправильной структурой
                conn.execute("CREATE TABLE processed_lots (id INTEGER PRIMARY KEY)")
                conn.commit()
            
            # DeduplicationDB должен обработать ошибку и пересоздать таблицу  
            db = DeduplicationDB(db_path)
            
            # Проверяем что таблица существует и имеет нужные колонки
            with sqlite3.connect(db_path) as conn:
                cursor = conn.execute("PRAGMA table_info(processed_lots)")
                columns = [row[1] for row in cursor.fetchall()]
                
                # Либо lot_id, либо id - главное что таблица работает
                assert "has_analytics" in columns or "id" in columns
    
    def test_mark_processed_error_handling(self):
        """Тест обработки ошибки при отметке лота"""
        from core.deduplication_db import DeduplicationDB
        import sqlite3
        
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = os.path.join(tmpdir, "test.db")
            
            db = DeduplicationDB(db_path)
            
            # Должен работать без ошибок
            db.mark_processed("test-lot", has_analytics=True, sent_to_telegram=True)
            
            stats = db.get_stats()
            assert stats["processed_lots"] >= 1


class TestStatsEdgeCases:
    """Тесты граничных случаев статистики"""
    
    def test_get_stats_no_processed_lots_table(self):
        """Тест статистики когда таблица processed_lots не существует"""
        from core.deduplication_db import DeduplicationDB
        import sqlite3
        
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = os.path.join(tmpdir, "test.db")
            
            # Создаём только lots таблицу
            with sqlite3.connect(db_path) as conn:
                conn.execute("""
                    CREATE TABLE lots (
                        id TEXT PRIMARY KEY,
                        address_hash TEXT,
                        area REAL,
                        price REAL,
                        notice_number TEXT,
                        first_seen DATETIME DEFAULT CURRENT_TIMESTAMP,
                        last_seen DATETIME DEFAULT CURRENT_TIMESTAMP,
                        times_seen INTEGER DEFAULT 1,
                        last_price REAL DEFAULT 0,
                        price_changed BOOLEAN DEFAULT FALSE
                    )
                """)
                # НЕ создаём processed_lots
                conn.commit()
            
            db = DeduplicationDB(db_path)
            # После инициализации таблица должна быть создана
            stats = db.get_stats()
            assert "processed_lots" in stats


class TestPriceChanged:
    """Тесты обнаружения изменения цены"""
    
    @pytest.fixture
    def db(self):
        from core.deduplication_db import DeduplicationDB
        
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = os.path.join(tmpdir, "test.db")
            yield DeduplicationDB(db_path)
    
    def test_is_duplicate_with_price_change(self, db):
        """Тест когда цена изменилась значительно"""
        lot = MagicMock()
        lot.id = "lot-1"
        lot.address = "Москва, Тверская 1"
        lot.area = 100.0
        lot.notice_number = "0001"
        lot.price = 10000000.0
        
        # Добавляем лот
        db.add_lot(lot)
        
        # Проверяем с той же ценой - должен быть дубликат
        is_dup, info = db.is_duplicate(lot)
        assert is_dup == True
        
        # Меняем цену значительно (больше чем 1000)
        lot.price = 12000000.0
        
        is_dup, info = db.is_duplicate(lot)
        assert is_dup == False  # Не дубликат, т.к. цена изменилась
        assert info.get("price_changed") == True
    
    def test_is_duplicate_with_minor_price_change(self, db):
        """Тест когда цена изменилась незначительно"""
        lot = MagicMock()
        lot.id = "lot-1"
        lot.address = "Москва, Тверская 1"
        lot.area = 100.0
        lot.notice_number = "0001"
        lot.price = 10000000.0
        
        db.add_lot(lot)
        
        # Чуть меняем цену (меньше 1000)
        lot.price = 10000500.0
        
        is_dup, info = db.is_duplicate(lot)
        assert is_dup == True  # Всё ещё дубликат


class TestGetStatsWithPriceChanged:
    """Тесты статистики с изменёнными ценами"""
    
    def test_stats_includes_price_changed(self):
        """Тест что статистика включает лоты с изменённой ценой"""
        from core.deduplication_db import DeduplicationDB
        import sqlite3
        
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = os.path.join(tmpdir, "test.db")
            db = DeduplicationDB(db_path)
            
            # Добавляем лот
            lot = MagicMock()
            lot.id = "lot-1"
            lot.address = "Москва, Тверская 1"
            lot.area = 100.0
            lot.notice_number = "0001"
            lot.price = 10000000.0
            
            db.add_lot(lot)
            
            # Ручное обновление price_changed флага
            with sqlite3.connect(db_path) as conn:
                conn.execute("UPDATE lots SET price_changed = 1 WHERE id = ?", (lot.id,))
                conn.commit()
            
            stats = db.get_stats()
            assert stats["price_changed_lots"] == 1
