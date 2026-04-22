"""
Тесты для core/database.py
"""

import pytest
import tempfile
import os
from pathlib import Path


class TestDatabaseInit:
    """Тесты инициализации базы данных"""
    
    def test_database_creation(self):
        """Тест создания базы данных"""
        from core.database import Database
        
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "test.db"
            db = Database(db_path)
            
            assert db_path.exists()
    
    def test_database_tables_created(self):
        """Тест создания таблиц"""
        from core.database import Database
        
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "test.db"
            db = Database(db_path)
            
            with db.get_connection() as conn:
                # Проверяем что таблицы созданы
                cursor = conn.execute("""
                    SELECT name FROM sqlite_master 
                    WHERE type='table' AND name IN ('lots', 'offers', 'lot_offers')
                """)
                tables = [row[0] for row in cursor.fetchall()]
                
                assert "lots" in tables
                assert "offers" in tables
                assert "lot_offers" in tables


class TestLotOperations:
    """Тесты операций с лотами"""
    
    @pytest.fixture
    def db(self):
        """Создаем временную базу данных для каждого теста"""
        from core.database import Database
        
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "test.db"
            yield Database(db_path)
    
    def test_add_lot_new(self, db):
        """Тест добавления нового лота"""
        lot_data = {
            "id": "lot-1",
            "name": "Тестовый лот",
            "address": "Москва, Тверская 1",
            "area": 100.0,
            "price": 10000000.0,
            "auction_url": "https://example.com/lot-1"
        }
        
        result = db.add_lot(lot_data)
        
        assert result is True  # Новый лот
    
    def test_add_lot_duplicate(self, db):
        """Тест добавления дубликата"""
        lot_data = {
            "id": "lot-1",
            "name": "Тестовый лот",
            "address": "Москва, Тверская 1",
            "area": 100.0,
            "price": 10000000.0
        }
        
        db.add_lot(lot_data)
        
        # Второй раз тот же лот
        lot_data_dup = {
            "id": "lot-2",  # Другой ID но те же данные
            "name": "Тот же лот",
            "address": "Москва, Тверская 1",
            "area": 100.0,
            "price": 10000000.0
        }
        
        result = db.add_lot(lot_data_dup)
        
        assert result is False  # Дубликат
    
    def test_is_lot_duplicate_true(self, db):
        """Тест проверки дубликата - True"""
        lot_data = {
            "id": "lot-1",
            "name": "Тестовый лот",
            "address": "Москва, Тверская 1",
            "area": 100.0,
            "price": 10000000.0
        }
        
        db.add_lot(lot_data)
        
        assert db.is_lot_duplicate(lot_data) is True
    
    def test_is_lot_duplicate_false(self, db):
        """Тест проверки дубликата - False"""
        lot_data = {
            "address": "Санкт-Петербург, Невский 1",
            "area": 200.0,
            "price": 20000000.0
        }
        
        assert db.is_lot_duplicate(lot_data) is False
    
    def test_calculate_lot_hash(self, db):
        """Тест вычисления хеша лота"""
        lot_data = {
            "address": "Москва, Тверская 1",
            "area": 100.0,
            "price": 10000000.0
        }
        
        hash1 = db._calculate_lot_hash(lot_data)
        hash2 = db._calculate_lot_hash(lot_data)
        
        assert hash1 == hash2  # Одинаковые данные - одинаковый хеш
        assert len(hash1) == 32  # MD5 хеш


class TestOfferOperations:
    """Тесты операций с объявлениями"""
    
    @pytest.fixture
    def db(self):
        """Создаем временную базу данных для каждого теста"""
        from core.database import Database
        
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "test.db"
            yield Database(db_path)
    
    def test_add_offer_new(self, db):
        """Тест добавления нового объявления"""
        offer_data = {
            "id": "offer-1",
            "cian_id": "12345",
            "address": "Москва, Арбат 5",
            "price": 5000000.0,
            "area": 50.0,
            "type": "sale",
            "url": "https://cian.ru/12345"
        }
        
        result = db.add_offer(offer_data)
        
        assert result is True
    
    def test_add_offer_duplicate_by_cian_id(self, db):
        """Тест добавления дубликата по cian_id"""
        offer_data = {
            "id": "offer-1",
            "cian_id": "12345",
            "address": "Москва, Арбат 5",
            "price": 5000000.0,
            "area": 50.0,
            "type": "sale"
        }
        
        db.add_offer(offer_data)
        
        offer_data_dup = {
            "id": "offer-2",
            "cian_id": "12345",  # Тот же cian_id
            "address": "Другой адрес",
            "price": 6000000.0,
            "area": 60.0,
            "type": "sale"
        }
        
        result = db.add_offer(offer_data_dup)
        
        assert result is False
    
    def test_is_offer_duplicate(self, db):
        """Тест проверки дубликата объявления"""
        offer_data = {
            "cian_id": "12345",
            "address": "Москва",
            "price": 5000000.0,
            "area": 50.0,
            "type": "sale"
        }
        
        db.add_offer({**offer_data, "id": "offer-1"})
        
        assert db.is_offer_duplicate(offer_data) is True
    
    def test_calculate_offer_hash_with_cian_id(self, db):
        """Тест хеша с cian_id"""
        offer_data = {
            "cian_id": "12345",
            "address": "Москва",
            "price": 5000000.0
        }
        
        hash1 = db._calculate_offer_hash(offer_data)
        
        # Изменяем другие поля - хеш должен остаться тем же (основан только на cian_id)
        offer_data2 = {
            "cian_id": "12345",
            "address": "Другой адрес",
            "price": 9999999.0
        }
        
        hash2 = db._calculate_offer_hash(offer_data2)
        
        assert hash1 == hash2
    
    def test_calculate_offer_hash_without_cian_id(self, db):
        """Тест хеша без cian_id"""
        offer_data1 = {
            "address": "Москва, Арбат 5",
            "price": 5000000.0,
            "area": 50.0,
            "type": "sale"
        }
        
        offer_data2 = {
            "address": "Москва, Арбат 6",  # Другой адрес
            "price": 5000000.0,
            "area": 50.0,
            "type": "sale"
        }
        
        hash1 = db._calculate_offer_hash(offer_data1)
        hash2 = db._calculate_offer_hash(offer_data2)
        
        assert hash1 != hash2


class TestLinkOperations:
    """Тесты связей лот-объявление"""
    
    @pytest.fixture
    def db(self):
        from core.database import Database
        
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "test.db"
            yield Database(db_path)
    
    def test_link_lot_offer(self, db):
        """Тест создания связи"""
        # Добавляем лот и объявление
        db.add_lot({
            "id": "lot-1",
            "name": "Лот",
            "address": "Москва",
            "area": 100.0,
            "price": 10000000.0
        })
        
        db.add_offer({
            "id": "offer-1",
            "cian_id": "12345",
            "address": "Москва",
            "price": 5000000.0,
            "area": 50.0,
            "type": "sale"
        })
        
        # Создаем связь
        db.link_lot_offer("lot-1", "offer-1")
        
        # Проверяем
        with db.get_connection() as conn:
            cursor = conn.execute(
                "SELECT * FROM lot_offers WHERE lot_id = ? AND offer_id = ?",
                ("lot-1", "offer-1")
            )
            link = cursor.fetchone()
            
            assert link is not None


class TestStats:
    """Тесты статистики"""
    
    @pytest.fixture
    def db(self):
        from core.database import Database
        
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "test.db"
            yield Database(db_path)
    
    def test_get_stats_empty(self, db):
        """Тест статистики пустой базы"""
        stats = db.get_stats()
        
        assert stats["total_lots"] == 0
        assert stats["total_offers"] == 0
        assert stats["total_links"] == 0
    
    def test_get_stats_with_data(self, db):
        """Тест статистики с данными"""
        # Добавляем данные
        db.add_lot({
            "id": "lot-1", "name": "Лот 1", 
            "address": "Москва 1", "area": 100.0, "price": 10000000.0
        })
        db.add_lot({
            "id": "lot-2", "name": "Лот 2", 
            "address": "Москва 2", "area": 200.0, "price": 20000000.0
        })
        db.add_offer({
            "id": "offer-1", "cian_id": "111",
            "address": "Москва", "price": 5000000.0, "area": 50.0, "type": "sale"
        })
        
        db.link_lot_offer("lot-1", "offer-1")
        
        stats = db.get_stats()
        
        assert stats["total_lots"] == 2
        assert stats["total_offers"] == 1
        assert stats["total_links"] == 1
        assert "new_lots_24h" in stats
        assert "new_offers_24h" in stats


class TestCleanup:
    """Тесты очистки данных"""
    
    @pytest.fixture
    def db(self):
        from core.database import Database
        
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "test.db"
            yield Database(db_path)
    
    def test_cleanup_returns_dict(self, db):
        """Тест что cleanup возвращает словарь"""
        result = db.cleanup_old_data(days=30)
        
        assert "lots_deleted" in result
        assert "offers_deleted" in result
    
    def test_cleanup_no_old_data(self, db):
        """Тест очистки без старых данных"""
        # Добавляем свежие данные
        db.add_lot({
            "id": "lot-1", "name": "Лот", 
            "address": "Москва", "area": 100.0, "price": 10000000.0
        })
        
        result = db.cleanup_old_data(days=30)
        
        # Свежий лот не должен быть удален
        assert result["lots_deleted"] == 0


class TestConnectionManager:
    """Тесты контекстного менеджера соединений"""
    
    def test_connection_context_manager(self):
        """Тест контекстного менеджера"""
        from core.database import Database
        
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "test.db"
            db = Database(db_path)
            
            with db.get_connection() as conn:
                # Соединение должно работать
                cursor = conn.execute("SELECT 1")
                assert cursor.fetchone()[0] == 1
