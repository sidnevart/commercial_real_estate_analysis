"""
Система кеширования объявлений для избежания повторного парсинга
"""
import sqlite3
import json
import hashlib
import logging
from datetime import datetime, timedelta
from typing import List, Optional, Dict, Any
from pathlib import Path
from core.models import Offer

logger = logging.getLogger(__name__)

class OffersCache:
    """Кеш для объявлений CIAN"""
    
    def __init__(self, db_path: str = "data/offers_cache.db"):
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(exist_ok=True)
        self._init_db()
        self._apply_migrations()
    
    def _init_db(self):
        """Инициализация базы данных кеша"""
        with sqlite3.connect(self.db_path) as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS cached_offers (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    search_key TEXT NOT NULL,
                    offer_url TEXT NOT NULL,
                    offer_data TEXT NOT NULL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    expires_at TIMESTAMP,
                    UNIQUE(search_key, offer_url)
                )
            """)
            
            conn.execute("""
                CREATE TABLE IF NOT EXISTS cache_metadata (
                    search_key TEXT PRIMARY KEY,
                    search_params TEXT,
                    total_offers INTEGER,
                    cached_count INTEGER,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    expires_at TIMESTAMP
                )
            """)
            
            conn.execute("CREATE INDEX IF NOT EXISTS idx_search_key ON cached_offers(search_key)")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_expires_at ON cached_offers(expires_at)")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_offer_url ON cached_offers(offer_url)")
            
            conn.commit()

    def _apply_migrations(self):
        with sqlite3.connect(self.db_path) as conn:
            try:
                cursor = conn.execute("PRAGMA table_info(cached_offers)")
                columns = [row[1] for row in cursor.fetchall()]
                
                if 'distance_to_lot' not in columns:
                    logger.info("🔄 Выполняем миграцию: добавление колонки distance_to_lot")
                    conn.execute("ALTER TABLE cached_offers ADD COLUMN distance_to_lot REAL DEFAULT 0.0")
                    conn.commit()
                    logger.info("✅ Миграция completed: колонка distance_to_lot добавлена")
                else:
                    logger.debug("💾 Колонка distance_to_lot уже существует")
                    
            except sqlite3.OperationalError as e:
                logger.error(f"❌ Ошибка миграции: {e}")
                self._recreate_table_with_distance()
            
            try:
                conn.execute("""
                    CREATE TABLE IF NOT EXISTS migration_versions (
                        version INTEGER PRIMARY KEY,
                        applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                    )
                """)
                
                conn.execute("INSERT OR IGNORE INTO migration_versions (version) VALUES (1)")
                conn.commit()
                
            except Exception as e:
                logger.warning(f"⚠️ Ошибка создания таблицы миграций: {e}")

    def _recreate_table_with_distance(self):
        logger.warning("🔄 Пересоздание таблицы cached_offers с колонкой distance_to_lot")
        
        with sqlite3.connect(self.db_path) as conn:
            try:
                conn.execute("""
                    CREATE TABLE cached_offers_backup AS 
                    SELECT * FROM cached_offers
                """)
                
                conn.execute("DROP TABLE cached_offers")
                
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
                
                conn.execute("""
                    INSERT INTO cached_offers (search_key, offer_url, offer_data, created_at, expires_at, distance_to_lot)
                    SELECT search_key, offer_url, offer_data, created_at, expires_at, 0.0
                    FROM cached_offers_backup
                """)
                
                conn.execute("DROP TABLE cached_offers_backup")
                
                conn.execute("CREATE INDEX IF NOT EXISTS idx_search_key ON cached_offers(search_key)")
                conn.execute("CREATE INDEX IF NOT EXISTS idx_expires_at ON cached_offers(expires_at)")
                conn.execute("CREATE INDEX IF NOT EXISTS idx_offer_url ON cached_offers(offer_url)")
                
                conn.commit()
                logger.info("✅ Таблица cached_offers успешно пересоздана с колонкой distance_to_lot")
                
            except Exception as e:
                logger.error(f"❌ Ошибка пересоздания таблицы: {e}")
                try:
                    conn.execute("DROP TABLE IF EXISTS cached_offers")
                    conn.execute("DROP TABLE IF EXISTS cached_offers_backup")
                    self._init_db()  
                    logger.warning("⚠️ Кеш очищен и создан заново")
                except Exception as cleanup_error:
                    logger.error(f"❌ Ошибка очистки: {cleanup_error}")


    def _init_database(self):
        """Инициализирует базу данных для кеша"""
        with sqlite3.connect(self.db_path) as conn:
            
            try:
                conn.execute("ALTER TABLE cached_offers ADD COLUMN distance_to_lot REAL DEFAULT 0.0")
                logger.info("✅ Добавлена колонка distance_to_lot в кеш")
            except sqlite3.OperationalError:
                pass
            
            conn.commit()
    def recalculate_districts_in_cache(self, address: str, lot_area: float, offer_type: str, parser, segment_key: str = "office") -> int:
        search_key = self._generate_search_key(address, lot_area, offer_type, segment_key)
        updated_count = 0

        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.execute("""
                SELECT id, offer_data FROM cached_offers WHERE search_key = ?
            """, (search_key,))
            rows = cursor.fetchall()

            for row in rows:
                offer_id, offer_data_json = row
                offer_data = json.loads(offer_data_json)
                old_district = offer_data.get('district', '')

                new_district, _ = parser.extract_district_and_city(offer_data.get('address', ''))
                if new_district and new_district != old_district:
                    offer_data['district'] = new_district
                    conn.execute("""
                        UPDATE cached_offers SET offer_data = ? WHERE id = ?
                    """, (json.dumps(offer_data, ensure_ascii=False), offer_id))
                    updated_count += 1
                    logger.info(f"✅ Обновлен район для {offer_id}: '{old_district}' → '{new_district}'")

            conn.commit()
        logger.info(f"🎯 Пересчитано районов: {updated_count}")
        return updated_count

        
    @staticmethod
    def _normalize_address_for_key(address: str) -> str:
        """Нормализует адрес для cache-ключа: убирает префиксы г., г.о., г. о., г и т.д."""
        import re
        # Убираем "г.о.", "г. о." в начале и внутри адреса (с точками и без)
        normalized = re.sub(r'\bг\.?\s*о\.?\s+', '', address)
        # Убираем "г." или "г " (город без дополнений) — только если за ним идёт пробел/буква
        normalized = re.sub(r'\bг\.?\s+', '', normalized)
        # Нормализуем пробелы и регистр
        normalized = ' '.join(normalized.split()).lower()
        return normalized

    def _generate_search_key(self, address: str, lot_area: float, offer_type: str, segment_key: str = "office") -> str:
        normalized_address = self._normalize_address_for_key(address)
        key_data = f"{normalized_address}_{lot_area}_{offer_type}_{segment_key}"
        return hashlib.md5(key_data.encode()).hexdigest()
    
    def _offer_to_dict(self, offer: Offer) -> Dict[str, Any]:
        return {
            'id': offer.id,
            'title': getattr(offer, 'title', ''),
            'address': offer.address,
            'area': offer.area,
            'price': offer.price,
            'url': offer.url,
            'type': offer.type,
            'lot_uuid': offer.lot_uuid,
            'district': getattr(offer, 'district', ''),
            'price_per_sqm': getattr(offer, 'price_per_sqm', 0.0),
            'coordinates': getattr(offer, 'coordinates', None),
            'distance_to_lot': getattr(offer, 'distance_to_lot', 0.0),
            'segment_key': getattr(offer, 'segment_key', ''),
            'source': getattr(offer, 'source', ''),
            'search_url': getattr(offer, 'search_url', ''),
            'search_map_url': getattr(offer, 'search_map_url', ''),
            'fallback_strategy': getattr(offer, 'fallback_strategy', ''),
            'original_source': getattr(offer, 'original_source', ''),
        }



    def cache_offers(self, address: str, lot_area: float, offer_type: str,
                    offers: List[Offer], cache_hours: int = 24, segment_key: str = "office") -> None:
        search_key = self._generate_search_key(address, lot_area, offer_type, segment_key)
        expires_at = datetime.now() + timedelta(hours=cache_hours)
        
        logger.info(f"💾 Кеширование {len(offers)} объявлений для ключа: {search_key}")
        
        offers_with_distance = 0
        offers_without_distance = 0
        distance_stats = []
        
        for offer in offers:
            distance = getattr(offer, 'distance_to_lot', 0.0)
            if distance > 0.0:
                offers_with_distance += 1
                distance_stats.append(distance)
                logger.debug(f"   💾 {offer.id}: расстояние {distance:.2f} км")
            else:
                offers_without_distance += 1
                logger.debug(f"   ⚠️ {offer.id}: НЕТ расстояния")
        
        logger.info(f"   📊 Объявлений с рассчитанным расстоянием: {offers_with_distance}/{len(offers)}")
        
        if distance_stats:
            avg_distance = sum(distance_stats) / len(distance_stats)
            min_distance = min(distance_stats)
            max_distance = max(distance_stats)
            logger.info(f"   📊 Статистика расстояний: мин={min_distance:.2f}, макс={max_distance:.2f}, сред={avg_distance:.2f}")
        
        with sqlite3.connect(self.db_path) as conn:
            conn.execute("DELETE FROM cached_offers WHERE search_key = ?", (search_key,))
            
            for offer in offers:
                distance_value = getattr(offer, 'distance_to_lot', 0.0)
                
                if distance_value > 0.0:
                    logger.debug(f"   💾 Сохранение {offer.id}: distance={distance_value:.3f} км")
                else:
                    logger.debug(f"   ⚠️ Сохранение {offer.id}: distance=0.0 (требует пересчета)")
                
                offer_data = {
                    'id': offer.id,
                    'address': offer.address,
                    'area': offer.area,
                    'price': offer.price,
                    'url': offer.url,
                    'type': offer.type,
                    'lot_uuid': getattr(offer, 'lot_uuid', ''),
                    'district': getattr(offer, 'district', ''),
                    'price_per_sqm': getattr(offer, 'price_per_sqm', 0.0),
                    'coordinates': getattr(offer, 'coordinates', None),
                    'distance_to_lot': distance_value,
                    'segment_key': getattr(offer, 'segment_key', ''),
                }
                
                offer_json = json.dumps(offer_data, ensure_ascii=False)
                
                try:
                    conn.execute("""
                        INSERT INTO cached_offers 
                        (search_key, offer_url, offer_data, expires_at, distance_to_lot)
                        VALUES (?, ?, ?, ?, ?)
                    """, (search_key, offer.url, offer_json, expires_at, distance_value))
                except sqlite3.OperationalError as e:
                    if "no column named distance_to_lot" in str(e):
                        logger.error("❌ Колонка distance_to_lot отсутствует! Применяем экстренную миграцию...")
                        conn.close()
                        self._apply_migrations()
                        with sqlite3.connect(self.db_path) as new_conn:
                            new_conn.execute("""
                                INSERT INTO cached_offers 
                                (search_key, offer_url, offer_data, expires_at, distance_to_lot)
                                VALUES (?, ?, ?, ?, ?)
                            """, (search_key, offer.url, offer_json, expires_at, distance_value))
                            new_conn.commit()
                        return
                    else:
                        raise e
            
            search_params = json.dumps({
                'address': address,
                'lot_area': lot_area,
                'offer_type': offer_type,
                'segment_key': segment_key,
            }, ensure_ascii=False)
            
            conn.execute("""
                INSERT OR REPLACE INTO cache_metadata
                (search_key, search_params, total_offers, cached_count, expires_at)
                VALUES (?, ?, ?, ?, ?)
            """, (search_key, search_params, len(offers), len(offers), expires_at))
            
            conn.commit()
        
        logger.info(f"✅ Кешировано {len(offers)} объявлений (из них {offers_with_distance} с расстояниями)")

    def update_offer_distance(self, offer_id: str, distance: float) -> None:
        try:
            logger.info(f"🔄 Попытка обновления расстояния для {offer_id}: {distance:.3f} км")
            
            with sqlite3.connect(self.db_path) as conn:
                cursor = conn.execute("PRAGMA table_info(cached_offers)")
                columns = [row[1] for row in cursor.fetchall()]
                
                if 'distance_to_lot' not in columns:
                    logger.warning("⚠️ Колонка distance_to_lot не найдена, применяем миграцию...")
                    conn.close()
                    self._apply_migrations()
                    with sqlite3.connect(self.db_path) as new_conn:
                        self._update_distance_in_db(new_conn, offer_id, distance)
                    return
                
                cursor = conn.execute("""
                    SELECT COUNT(*) FROM cached_offers 
                    WHERE JSON_EXTRACT(offer_data, '$.id') = ?
                """, (offer_id,))
                
                count = cursor.fetchone()[0]
                if count == 0:
                    logger.warning(f"❌ Объявление {offer_id} не найдено в кеше для обновления расстояния")
                    return
                
                cursor = conn.execute("""
                    SELECT distance_to_lot, offer_data 
                    FROM cached_offers 
                    WHERE JSON_EXTRACT(offer_data, '$.id') = ?
                """, (offer_id,))
                
                result = cursor.fetchone()
                if result:
                    old_distance, offer_data_json = result
                    logger.debug(f"   🔄 Обновление {offer_id}: {old_distance} → {distance:.2f} км")
                    
                    try:
                        offer_data = json.loads(offer_data_json)
                        old_json_distance = offer_data.get('distance_to_lot', 0.0)
                        logger.debug(f"   📄 В JSON было: {old_json_distance}")
                    except:
                        pass
                else:
                    logger.warning(f"   ❌ Объявление {offer_id} не найдено в кеше")
                    return
                
                self._update_distance_in_db(conn, offer_id, distance)
                
                cursor = conn.execute("""
                    SELECT distance_to_lot, JSON_EXTRACT(offer_data, '$.distance_to_lot') 
                    FROM cached_offers 
                    WHERE JSON_EXTRACT(offer_data, '$.id') = ?
                """, (offer_id,))
                
                verification = cursor.fetchone()
                if verification:
                    new_column_distance, new_json_distance = verification
                    if abs(new_column_distance - distance) < 0.001 and abs(float(new_json_distance) - distance) < 0.001:
                        logger.info(f"   ✅ Верификация успешна: колонка={new_column_distance:.3f}, JSON={new_json_distance}")
                    else:
                        logger.error(f"   ❌ Верификация провалена: ожидали {distance:.3f}, получили колонка={new_column_distance}, JSON={new_json_distance}")
                
        except Exception as e:
            logger.error(f"❌ Ошибка обновления расстояния в кеше для {offer_id}: {e}")
            import traceback
            logger.error(f"Трейсбек: {traceback.format_exc()}")

    def _update_distance_in_db(self, conn, offer_id: str, distance: float):
        try:
            logger.debug(f"   📝 Обновление в БД для {offer_id}: {distance:.3f} км")
            
            cursor = conn.execute("""
                UPDATE cached_offers 
                SET distance_to_lot = ? 
                WHERE JSON_EXTRACT(offer_data, '$.id') = ?
            """, (distance, offer_id))
            
            column_updates = cursor.rowcount
            logger.debug(f"   📊 Обновлено записей в колонке: {column_updates}")
            
            cursor = conn.execute("""
                UPDATE cached_offers 
                SET offer_data = JSON_SET(offer_data, '$.distance_to_lot', ?)
                WHERE JSON_EXTRACT(offer_data, '$.id') = ?
            """, (distance, offer_id))
            
            json_updates = cursor.rowcount
            logger.debug(f"   📊 Обновлено записей в JSON: {json_updates}")
            
            conn.commit()
            
            if column_updates > 0 and json_updates > 0:
                logger.info(f"✅ Обновлено расстояние в кеше: {offer_id} = {distance:.2f} км")
            else:
                logger.warning(f"⚠️ Объявление {offer_id} не найдено в кеше для обновления расстояния (обновлено: колонка={column_updates}, JSON={json_updates})")
                
        except Exception as e:
            logger.error(f"❌ Ошибка в _update_distance_in_db: {e}")
            raise  

    def emergency_clear_cache(self):
        try:
            if self.db_path.exists():
                self.db_path.unlink()
                logger.warning("🗑️ ЭКСТРЕННАЯ ОЧИСТКА: база данных кеша удалена")
            self._init_db()
            self._apply_migrations()
            logger.info("✅ Кеш пересоздан с правильной структурой")
        except Exception as e:
            logger.error(f"❌ Ошибка экстренной очистки: {e}")

    



    def get_cached_offers(self, address: str, lot_area: float, offer_type: str, segment_key: str = "office") -> Optional[List[Offer]]:
        search_key = self._generate_search_key(address, lot_area, offer_type, segment_key)
        
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.execute("""
                SELECT total_offers, cached_count, expires_at 
                FROM cache_metadata 
                WHERE search_key = ? AND expires_at > ?
            """, (search_key, datetime.now()))
            
            metadata = cursor.fetchone()
            if not metadata:
                logger.debug(f"❌ Кеш не найден или истек для ключа: {search_key}")
                return None
            
            total_offers, cached_count, expires_at = metadata
            logger.info(f"🗄️ Найден кеш для ключа: {search_key} ({cached_count} объявлений)")
            
            cursor = conn.execute("""
                SELECT offer_data, distance_to_lot FROM cached_offers 
                WHERE search_key = ? AND expires_at > ?
                ORDER BY id
            """, (search_key, datetime.now()))
            
            offers = []
            offers_with_cached_distance = 0
            offers_need_recalc = 0
            
            for row in cursor.fetchall():
                try:
                    offer_data_json, column_distance = row
                    offer_data = json.loads(offer_data_json)
                    
                    json_distance = offer_data.get('distance_to_lot', 0.0)
                    
                    final_distance = max(float(column_distance or 0.0), float(json_distance or 0.0))
                    
                    if final_distance > 0.0 and final_distance != json_distance:
                        offer_data['distance_to_lot'] = final_distance
                        logger.debug(f"   🔄 Синхронизация расстояний для {offer_data['id']}: JSON={json_distance} → колонка={final_distance}")
                    
                    offer = self._dict_to_offer(offer_data, search_key=search_key)

                    if getattr(offer, 'distance_to_lot', 0.0) > 0.0:
                        offers_with_cached_distance += 1
                    else:
                        offers_need_recalc += 1

                    offers.append(offer)

                except Exception as e:
                    logger.warning(f"Ошибка при восстановлении объявления из кеша: {e}")
                    continue

            logger.info(f"✅ Восстановлено {len(offers)} объявлений из кеша:")
            logger.info(f"   • С кешированным расстоянием: {offers_with_cached_distance}")
            logger.info(f"   • Требуют пересчета: {offers_need_recalc}")
            
            return offers
    
    def cache_offers1(self, address: str, lot_area: float, offer_type: str, 
                    offers: List[Offer], cache_hours: int = 24) -> None:
        search_key = self._generate_search_key(address, lot_area, offer_type)
        expires_at = datetime.now() + timedelta(hours=cache_hours)
        
        logger.info(f"🗄️ Кеширование {len(offers)} объявлений для ключа: {search_key}")
        
        with sqlite3.connect(self.db_path) as conn:
            conn.execute("DELETE FROM cached_offers WHERE search_key = ?", (search_key,))
            
            for offer in offers:
                offer_data = json.dumps(self._offer_to_dict(offer), ensure_ascii=False)
                conn.execute("""
                    INSERT OR REPLACE INTO cached_offers 
                    (search_key, offer_url, offer_data, expires_at)
                    VALUES (?, ?, ?, ?)
                """, (search_key, offer.url, offer_data, expires_at))
            
            search_params = json.dumps({
                'address': address,
                'lot_area': lot_area,
                'offer_type': offer_type
            }, ensure_ascii=False)
            
            conn.execute("""
                INSERT OR REPLACE INTO cache_metadata
                (search_key, search_params, total_offers, cached_count, expires_at)
                VALUES (?, ?, ?, ?, ?)
            """, (search_key, search_params, len(offers), len(offers), expires_at))
            
            conn.commit()
        
        logger.info(f"✅ Кеширование завершено для ключа: {search_key}")



    def _dict_to_offer(self, data: Dict[str, Any], search_key: str = "") -> Offer:
        # Сохраняем original_source — что было у оффера ДО попадания в кэш
        original_src = data.get('source', '') or data.get('original_source', '')
        offer = Offer(
            id=data['id'],
            title=data.get('title', ''),
            address=data['address'],
            area=data['area'],
            price=data['price'],
            url=data['url'],
            type=data['type'],
            lot_uuid=data['lot_uuid'],
            segment_key=data.get('segment_key', ''),
            source='offers_cache',
            original_source=original_src,
            cache_key=search_key,
            fallback_strategy=data.get('fallback_strategy', ''),
        )

        offer.district = data.get('district', '')
        offer.price_per_sqm = data.get('price_per_sqm', 0.0)
        offer.coordinates = data.get('coordinates', None)
        offer.search_url = data.get('search_url', '')
        offer.search_map_url = data.get('search_map_url', '')
        
        cached_distance = data.get('distance_to_lot', 0.0)
        
        if isinstance(cached_distance, str):
            try:
                cached_distance = float(cached_distance)
            except (ValueError, TypeError):
                cached_distance = 0.0
        
        if cached_distance is not None and cached_distance > 0.0:
            offer.distance_to_lot = cached_distance
            logger.debug(f"💾 Восстановлено расстояние из кеша: {offer.id} = {cached_distance:.2f} км")
        else:
            offer.distance_to_lot = 0.0
            logger.debug(f"⚠️ Кеш: расстояние = {cached_distance}, будет пересчитано для {offer.id}")
        
        return offer

    def get_cached_offers(self, address: str, lot_area: float, offer_type: str, segment_key: str = "office") -> Optional[List[Offer]]:
        search_key = self._generate_search_key(address, lot_area, offer_type, segment_key)
        
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.execute("""
                SELECT total_offers, cached_count, expires_at 
                FROM cache_metadata 
                WHERE search_key = ? AND expires_at > ?
            """, (search_key, datetime.now()))
            
            metadata = cursor.fetchone()
            if not metadata:
                logger.debug(f"❌ Кеш не найден или истек для ключа: {search_key}")
                return None
            
            total_offers, cached_count, expires_at = metadata
            logger.info(f"🗄️ Найден кеш для ключа: {search_key} ({cached_count} объявлений)")
            
            cursor = conn.execute("""
                SELECT offer_data, distance_to_lot FROM cached_offers 
                WHERE search_key = ? AND expires_at > ?
                ORDER BY id
            """, (search_key, datetime.now()))
            
            offers = []
            offers_with_cached_distance = 0
            offers_need_recalc = 0
            
            for row in cursor.fetchall():
                try:
                    offer_data_json, column_distance = row
                    offer_data = json.loads(offer_data_json)
                    
                    json_distance = offer_data.get('distance_to_lot', 0.0)
                    
                    final_distance = max(float(column_distance or 0.0), float(json_distance or 0.0))
                    
                    if final_distance > 0.0 and final_distance != json_distance:
                        offer_data['distance_to_lot'] = final_distance
                        logger.debug(f"   🔄 Синхронизация расстояний для {offer_data['id']}: JSON={json_distance} → колонка={final_distance}")
                    
                    offer = self._dict_to_offer(offer_data, search_key=search_key)

                    if getattr(offer, 'distance_to_lot', 0.0) > 0.0:
                        offers_with_cached_distance += 1
                    else:
                        offers_need_recalc += 1

                    offers.append(offer)

                except Exception as e:
                    logger.warning(f"Ошибка при восстановлении объявления из кеша: {e}")
                    continue

            logger.info(f"✅ Восстановлено {len(offers)} объявлений из кеша:")
            logger.info(f"   • С кешированным расстоянием: {offers_with_cached_distance}")
            logger.info(f"   • Требуют пересчета: {offers_need_recalc}")
            
            return offers


    
    
    def is_cached(self, address: str, lot_area: float, offer_type: str) -> bool:
        search_key = self._generate_search_key(address, lot_area, offer_type)
        
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.execute("""
                SELECT COUNT(*) FROM cache_metadata 
                WHERE search_key = ? AND expires_at > ?
            """, (search_key, datetime.now()))
            
            return cursor.fetchone()[0] > 0
    
    def cleanup_expired(self) -> int:
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.execute("""
                DELETE FROM cached_offers WHERE expires_at < ?
            """, (datetime.now(),))
            
            deleted_offers = cursor.rowcount
            
            cursor = conn.execute("""
                DELETE FROM cache_metadata WHERE expires_at < ?
            """, (datetime.now(),))
            
            deleted_metadata = cursor.rowcount
            
            conn.commit()
            
            logger.info(f"🗑️ Очищено {deleted_offers} объявлений и {deleted_metadata} метаданных")
            return deleted_offers + deleted_metadata
    
    def get_cache_stats(self) -> Dict[str, Any]:
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.execute("SELECT COUNT(*) FROM cached_offers")
            total_offers = cursor.fetchone()[0]
            
            cursor = conn.execute("SELECT COUNT(*) FROM cache_metadata")
            total_searches = cursor.fetchone()[0]
            
            cursor = conn.execute("""
                SELECT COUNT(*) FROM cached_offers WHERE expires_at > ?
            """, (datetime.now(),))
            valid_offers = cursor.fetchone()[0]
            
            cursor = conn.execute("""
                SELECT COUNT(*) FROM cache_metadata WHERE expires_at > ?
            """, (datetime.now(),))
            valid_searches = cursor.fetchone()[0]
            
            return {
                'total_offers': total_offers,
                'total_searches': total_searches,
                'valid_offers': valid_offers,
                'valid_searches': valid_searches,
                'hit_rate': valid_offers / max(total_offers, 1) * 100
            }
    
    def clear_cache(self) -> None:
        with sqlite3.connect(self.db_path) as conn:
            conn.execute("DELETE FROM cached_offers")
            conn.execute("DELETE FROM cache_metadata")
            conn.commit()
        
        logger.info("🗑️ Кеш полностью очищен")

offers_cache = OffersCache()
