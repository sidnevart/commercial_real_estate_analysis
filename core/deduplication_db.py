import sqlite3
import hashlib
import logging
import os
from typing import Optional, Dict, Any
from datetime import datetime

logger = logging.getLogger(__name__)

class DeduplicationDB:
    def __init__(self, db_path: str = "data/deduplication.db"):
        self.db_path = db_path
        os.makedirs(os.path.dirname(db_path), exist_ok=True)
        self._init_db()
    
    def _init_db(self):
        """Инициализация базы данных с проверкой и обновлением структуры"""
        with sqlite3.connect(self.db_path) as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS lots (
                    id TEXT PRIMARY KEY,
                    address_hash TEXT NOT NULL,
                    area REAL NOT NULL,
                    price REAL NOT NULL,
                    notice_number TEXT,
                    first_seen DATETIME DEFAULT CURRENT_TIMESTAMP,
                    last_seen DATETIME DEFAULT CURRENT_TIMESTAMP,
                    times_seen INTEGER DEFAULT 1,
                    last_price REAL,
                    price_changed BOOLEAN DEFAULT FALSE
                )
            """)
            
            conn.execute("CREATE INDEX IF NOT EXISTS idx_address_hash ON lots(address_hash)")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_first_seen ON lots(first_seen)")
            
            conn.execute("""
                CREATE TABLE IF NOT EXISTS processed_lots (
                    lot_id TEXT PRIMARY KEY,
                    processed_date DATETIME DEFAULT CURRENT_TIMESTAMP,
                    has_analytics BOOLEAN DEFAULT FALSE,
                    sent_to_telegram BOOLEAN DEFAULT FALSE
                )
            """)
            
            self._check_and_add_missing_columns(conn)
    
    def _check_and_add_missing_columns(self, conn):
        try:
            cursor = conn.execute("PRAGMA table_info(processed_lots)")
            existing_columns = [column[1] for column in cursor.fetchall()]
            
            logger.info(f"Существующие колонки в processed_lots: {existing_columns}")
            
            required_columns = {
                'has_analytics': 'BOOLEAN DEFAULT FALSE',
                'sent_to_telegram': 'BOOLEAN DEFAULT FALSE'
            }
            
            for column_name, column_definition in required_columns.items():
                if column_name not in existing_columns:
                    logger.info(f"Добавляем недостающую колонку: {column_name}")
                    conn.execute(f"ALTER TABLE processed_lots ADD COLUMN {column_name} {column_definition}")
                    
            conn.commit()
            logger.info("Структура базы данных обновлена")
            
        except Exception as e:
            logger.error(f"Ошибка при обновлении структуры БД: {e}")
            logger.info("Пересоздаем таблицу processed_lots")
            conn.execute("DROP TABLE IF EXISTS processed_lots")
            conn.execute("""
                CREATE TABLE processed_lots (
                    lot_id TEXT PRIMARY KEY,
                    processed_date DATETIME DEFAULT CURRENT_TIMESTAMP,
                    has_analytics BOOLEAN DEFAULT FALSE,
                    sent_to_telegram BOOLEAN DEFAULT FALSE
                )
            """)
            conn.commit()
            logger.info("Таблица processed_lots пересоздана")
    
    def _get_lot_signature(self, lot) -> str:
        signature_data = f"{lot.address.strip().lower()}|{lot.area}|{lot.notice_number}"
        return hashlib.md5(signature_data.encode()).hexdigest()
    
    def is_duplicate(self, lot) -> tuple[bool, Optional[Dict]]:
        signature = self._get_lot_signature(lot)
        
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.execute(
                "SELECT * FROM lots WHERE address_hash = ? AND area = ?",
                (signature, lot.area)
            )
            existing = cursor.fetchone()
            
            if existing:
                price_changed = abs(existing[3] - lot.price) > 1000  
                
                if price_changed:
                    conn.execute("""
                        UPDATE lots 
                        SET last_seen = CURRENT_TIMESTAMP, 
                            times_seen = times_seen + 1,
                            last_price = price,
                            price = ?,
                            price_changed = 1
                        WHERE address_hash = ? AND area = ?
                    """, (lot.price, signature, lot.area))
                    
                    logger.info(f"📊 Лот {lot.id}: цена изменилась с {existing[3]:,.0f} на {lot.price:,.0f}")
                    return False, {
                        "price_changed": True,
                        "old_price": existing[3],
                        "lot_id": existing[0],
                    }
                else:
                    conn.execute("""
                        UPDATE lots 
                        SET last_seen = CURRENT_TIMESTAMP, 
                            times_seen = times_seen + 1
                        WHERE address_hash = ? AND area = ?
                    """, (signature, lot.area))
                    
                    return True, {
                        "existing": True,
                        "times_seen": existing[7],
                        "lot_id": existing[0],
                    }
            
            return False, None
    
    def add_lot(self, lot):
        signature = self._get_lot_signature(lot)
        
        with sqlite3.connect(self.db_path) as conn:
            conn.execute("""
                INSERT OR IGNORE INTO lots (id, address_hash, area, price, notice_number, last_price)
                VALUES (?, ?, ?, ?, ?, ?)
            """, (lot.id, signature, lot.area, lot.price, lot.notice_number, lot.price))

    def has_analytics(self, lot_id: str) -> bool:
        """Whether the lot completed CIAN enrichment and persistence."""
        with sqlite3.connect(self.db_path) as conn:
            row = conn.execute(
                "SELECT has_analytics FROM processed_lots WHERE lot_id = ?",
                (lot_id,),
            ).fetchone()
        return bool(row and row[0])
    
    def mark_processed(self, lot_id: str, has_analytics: bool = False, sent_to_telegram: bool = False):
        with sqlite3.connect(self.db_path) as conn:
            try:
                conn.execute("""
                    INSERT OR REPLACE INTO processed_lots 
                    (lot_id, has_analytics, sent_to_telegram)
                    VALUES (?, ?, ?)
                """, (lot_id, has_analytics, sent_to_telegram))
                conn.commit()
            except Exception as e:
                logger.error(f"Ошибка при отметке лота как обработанного: {e}")
                self._check_and_add_missing_columns(conn)
                conn.execute("""
                    INSERT OR REPLACE INTO processed_lots 
                    (lot_id, has_analytics, sent_to_telegram)
                    VALUES (?, ?, ?)
                """, (lot_id, has_analytics, sent_to_telegram))
                conn.commit()
    
    def get_stats(self) -> Dict[str, Any]:
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.execute("SELECT COUNT(*) FROM lots")
            total_lots = cursor.fetchone()[0]
            
            cursor = conn.execute("SELECT COUNT(*) FROM lots WHERE price_changed = 1")
            price_changed_lots = cursor.fetchone()[0]
            
            cursor = conn.execute("""
                SELECT name FROM sqlite_master 
                WHERE type='table' AND name='processed_lots'
            """)
            table_exists = cursor.fetchone() is not None
            
            if table_exists:
                cursor = conn.execute("SELECT COUNT(*) FROM processed_lots")
                processed_lots = cursor.fetchone()[0]
            else:
                processed_lots = 0
                logger.warning("Таблица processed_lots не существует")
            
            return {
                "total_lots": total_lots,
                "price_changed_lots": price_changed_lots,
                "processed_lots": processed_lots
            }

dedup_db = DeduplicationDB()
