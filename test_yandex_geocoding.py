#!/usr/bin/env python3
# filepath: /Users/artemsidnev/Documents/commercial_real_estate/test_yandex_geocoding.py
"""
Тест геокодирования Yandex API и определения расстояний для объявлений ЦИАН
БЕЗ нормализации адресов - отправляем как есть
"""
import asyncio
import logging
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import List, Optional, Tuple, Dict
from decimal import Decimal
import json
import math

# Добавляем путь к проекту
sys.path.append(str(Path(__file__).parent))

try:
    from yandex_geocoder import Client as YandexClient
    YANDEX_AVAILABLE = True
except ImportError:
    YANDEX_AVAILABLE = False
    print("❌ yandex-geo не установлен. Установите: pip install yandex-geo")
    sys.exit(1)

from core.models import Lot, Offer
from parser.torgi_async import fetch_lots
from parser.cian_minimal import fetch_nearby_offers, unformatted_address_to_cian_search_filter
from parser.main import calculate_district, calculate_lot_metrics

# Настройка логирования
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler('test_yandex_geocoding.log', encoding='utf-8')
    ]
)
logger = logging.getLogger(__name__)

# API ключ Yandex
YANDEX_API_KEY = "57a8cc50-0fa6-4dd7-9fdf-d1e43cf98b26"

class YandexGeocodingTester:
    """Тестировщик Yandex Geocoding API с определением расстояний"""
    
    def __init__(self, max_lots: int = 5, max_offers_per_lot: int = 10):
        if not YANDEX_AVAILABLE:
            raise ImportError("Yandex Geocoder не доступен")
        
        self.client = YandexClient(YANDEX_API_KEY)
        self.geocoding_cache = {}
        self.max_lots = max_lots
        self.max_offers_per_lot = max_offers_per_lot
        
        logger.info(f"🚀 Инициализация YandexGeocodingTester")
        logger.info(f"   Максимум лотов: {max_lots}")
        logger.info(f"   Максимум объявлений на лот: {max_offers_per_lot}")
        logger.info(f"   🔥 РЕЖИМ: БЕЗ НОРМАЛИЗАЦИИ - отправляем адреса как есть")
        
    def geocode_address_raw(self, address: str) -> Optional[Tuple[Decimal, Decimal]]:
        """Геокодирование адреса через Yandex API БЕЗ предварительной обработки"""
        if address in self.geocoding_cache:
            logger.debug(f"💾 Кэш попадание: {address}")
            return self.geocoding_cache[address]
        
        try:
            # Только базовая очистка - убираем лишние пробелы
            cleaned_address = ' '.join(address.split())
            
            logger.info(f"🔍 Yandex геокодирование RAW: '{cleaned_address}'")
            
            # Прямое геокодирование без нормализации
            coordinates = self.client.coordinates(cleaned_address)
            
            if coordinates:
                lon, lat = coordinates
                logger.info(f"✅ Yandex успех: {float(lon):.6f}, {float(lat):.6f}")
                self.geocoding_cache[address] = coordinates
                return coordinates
            else:
                logger.warning(f"❌ Yandex не нашел: '{cleaned_address}'")
                return None
                
        except Exception as e:
            logger.error(f"❌ Yandex ошибка для '{address}': {e}")
            return None
    
    def reverse_geocode(self, lon: Decimal, lat: Decimal) -> Optional[str]:
        """Обратное геокодирование"""
        try:
            logger.info(f"🔄 Yandex обратное геокодирование: {float(lon):.6f}, {float(lat):.6f}")
            
            address = self.client.address(lon, lat)
            
            if address:
                logger.info(f"✅ Обратное геокодирование: '{address}'")
                return address
            else:
                logger.warning(f"❌ Обратное геокодирование не удалось")
                return None
                
        except Exception as e:
            logger.error(f"❌ Ошибка обратного геокодирования: {e}")
            return None
    
    def calculate_distance(self, coords1: Tuple[Decimal, Decimal], coords2: Tuple[Decimal, Decimal]) -> float:
        """Расчет расстояния между двумя точками (формула гаверсинуса)"""
        lon1, lat1 = float(coords1[0]), float(coords1[1])
        lon2, lat2 = float(coords2[0]), float(coords2[1])
        
        # Переводим в радианы
        lon1, lat1, lon2, lat2 = map(math.radians, [lon1, lat1, lon2, lat2])
        
        # Формула гаверсинуса
        dlon = lon2 - lon1
        dlat = lat2 - lat1
        a = math.sin(dlat/2)**2 + math.cos(lat1) * math.cos(lat2) * math.sin(dlon/2)**2
        c = 2 * math.asin(math.sqrt(a))
        r = 6371  # Радиус Земли в километрах
        
        distance = c * r
        logger.debug(f"📏 Расстояние между {coords1} и {coords2}: {distance:.2f} км")
        return distance
    
    def filter_lots_for_testing(self, lots: List[Lot]) -> List[Lot]:
        """Фильтрует лоты для тестирования - приоритет проблемным адресам"""
        logger.info(f"🔍 Фильтрация лотов для тестирования из {len(lots)} доступных")
        
        # Проблемные адреса из задачи - будем искать точные совпадения
        problematic_keywords = [
            ["егорьевск", "верейка", "марта"],
            ["басманный", "чистопрудный"],
            ["мытищи", "академика", "каргина"],
            ["коньково", "островитянова"],
            ["лыткарино", "октябрьская"],
            ["крылатское", "крылатская"],
            ["сокольники", "стромынка"],
            ["бирюлево", "михневская"],
            ["обручевский", "обручева"]
        ]
        
        suitable_lots = []
        
        # Сначала ищем проблемные лоты
        for lot in lots:
            if len(suitable_lots) >= self.max_lots:
                break
                
            lot_address_lower = lot.address.lower()
            
            # Проверяем каждый набор проблемных ключевых слов
            for keywords in problematic_keywords:
                matches = sum(1 for keyword in keywords if keyword in lot_address_lower)
                
                # Если найдено 2+ совпадения из набора - это проблемный лот
                if matches >= 2:
                    if (lot.area >= 50 and lot.area <= 1000 and  # Широкий диапазон площадей
                        lot.address and len(lot.address) > 10 and  # Есть адрес
                        lot.property_category):  # Есть категория
                        
                        suitable_lots.append(lot)
                        logger.info(f"✅ Выбран ПРОБЛЕМНЫЙ лот: {lot.address}")
                        break
        
        # Если не хватает проблемных лотов, добираем обычными
        if len(suitable_lots) < self.max_lots:
            logger.info(f"Добираем обычными лотами ({len(suitable_lots)}/{self.max_lots})...")
            for lot in lots:
                if lot not in suitable_lots:
                    if (lot.area >= 60 and lot.area <= 600 and
                        lot.address and len(lot.address) > 15 and
                        lot.property_category):
                        
                        suitable_lots.append(lot)
                        logger.info(f"✅ Добавлен обычный лот: {lot.address[:60]}...")
                        if len(suitable_lots) >= self.max_lots:
                            break
        
        logger.info(f"📋 Выбрано {len(suitable_lots)} лотов для тестирования:")
        for i, lot in enumerate(suitable_lots, 1):
            logger.info(f"  {i}. {lot.name[:50]}... ({lot.area} м²)")
            logger.info(f"     АДРЕС: {lot.address}")
        
        return suitable_lots
    
    def filter_offers_by_area(self, offers: List[Offer], lot_area: float) -> List[Offer]:
        """Фильтрует объявления по площади [x/2, x*2]"""
        min_area = lot_area / 2
        max_area = lot_area * 2
        
        filtered = []
        for offer in offers:
            if min_area <= offer.area <= max_area:
                filtered.append(offer)
        
        logger.info(f"🔍 Фильтрация по площади [{min_area:.0f}, {max_area:.0f}] м²:")
        logger.info(f"   Было: {len(offers)} объявлений")
        logger.info(f"   Стало: {len(filtered)} объявлений")
        
        return filtered
    
    async def test_lot_with_yandex_geocoding(self, lot: Lot) -> dict:
        """Тестирует лот с Yandex геокодированием БЕЗ нормализации"""
        logger.info(f"\n{'='*120}")
        logger.info(f"🎯 ТЕСТ ЛОТА С YANDEX GEOCODING (RAW): {lot.id}")
        logger.info(f"📝 Название: {lot.name}")
        logger.info(f"📍 ОРИГИНАЛЬНЫЙ АДРЕС: {lot.address}")
        logger.info(f"📐 Площадь: {lot.area} м²")
        logger.info(f"💰 Цена: {lot.price:,.0f} ₽")
        logger.info(f"🏢 Категория: {lot.property_category}")
        logger.info(f"{'='*120}")
        
        test_result = {
            "lot_id": lot.id,
            "lot_name": lot.name,
            "lot_address_original": lot.address,
            "lot_area": lot.area,
            "lot_price": lot.price,
            "lot_category": lot.property_category,
            "start_time": datetime.now().isoformat(),
            "lot_coordinates": None,
            "lot_reverse_address": None,
            "district": None,
            "search_filter": None,
            "cian_parsing": {
                "sale_offers_found": 0,
                "rent_offers_found": 0,
                "sale_offers_filtered": 0,
                "rent_offers_filtered": 0,
                "parsing_time": 0
            },
            "geocoding_results": {
                "lot_geocoded": False,
                "offers_geocoded": 0,
                "offers_total": 0,
                "geocoding_success_rate": 0,
                "geocoding_mode": "RAW - без нормализации"
            },
            "distance_analysis": {
                "distances_calculated": 0,
                "avg_distance": 0,
                "min_distance": 0,
                "max_distance": 0,
                "within_1km": 0,
                "within_3km": 0,
                "within_5km": 0
            },
            "offers_with_distances": [],
            "errors": [],
            "success": False
        }
        
        try:
            # 1. Геокодируем ОРИГИНАЛЬНЫЙ адрес лота
            logger.info("1️⃣ ГЕОКОДИРОВАНИЕ ОРИГИНАЛЬНОГО АДРЕСА ЛОТА")
            logger.info("-" * 80)
            logger.info(f"   📍 Отправляем в Yandex: '{lot.address}'")
            
            lot_coords = self.geocode_address_raw(lot.address)
            
            if lot_coords:
                test_result["lot_coordinates"] = {
                    "lon": float(lot_coords[0]),
                    "lat": float(lot_coords[1])
                }
                test_result["geocoding_results"]["lot_geocoded"] = True
                logger.info(f"✅ Лот успешно геокодирован БЕЗ нормализации!")
                
                # Проверяем обратным геокодированием
                reverse_address = self.reverse_geocode(lot_coords[0], lot_coords[1])
                if reverse_address:
                    test_result["lot_reverse_address"] = reverse_address
                    logger.info(f"🔄 Обратный адрес: {reverse_address}")
                    logger.info(f"🔄 Сравнение:")
                    logger.info(f"   Оригинал: {lot.address}")
                    logger.info(f"   Обратный: {reverse_address}")
                
            else:
                logger.error(f"❌ Не удалось геокодировать ОРИГИНАЛЬНЫЙ адрес лота")
                test_result["errors"].append("Геокодирование оригинального адреса не удалось")
                test_result["success"] = False
                return test_result
            
            # 2. Определяем район
            logger.info("2️⃣ ОПРЕДЕЛЕНИЕ РАЙОНА")
            logger.info("-" * 80)
            lot.district = calculate_district(lot.address)
            test_result["district"] = lot.district
            logger.info(f"   Район: {lot.district}")
            
            # 3. Создаем поисковый фильтр для ЦИАН
            logger.info("3️⃣ СОЗДАНИЕ ПОИСКОВОГО ФИЛЬТРА ЦИАН")
            logger.info("-" * 80)
            search_filter = unformatted_address_to_cian_search_filter(lot.address)
            test_result["search_filter"] = search_filter
            logger.info(f"   Фильтр: {search_filter}")
            
            # 4. Парсим объявления с ЦИАН
            logger.info("4️⃣ ПАРСИНГ ОБЪЯВЛЕНИЙ ЦИАН")
            logger.info("-" * 80)
            
            start_parse_time = time.time()
            
            sale_offers, rent_offers = fetch_nearby_offers(
                search_filter, 
                str(lot.uuid), 
                lot.property_category
            )
            
            parse_duration = time.time() - start_parse_time
            
            test_result["cian_parsing"]["sale_offers_found"] = len(sale_offers)
            test_result["cian_parsing"]["rent_offers_found"] = len(rent_offers)
            test_result["cian_parsing"]["parsing_time"] = parse_duration
            
            logger.info(f"   Время парсинга: {parse_duration:.1f} сек")
            logger.info(f"   Найдено: {len(sale_offers)} продаж, {len(rent_offers)} аренд")
            
            # 5. Фильтруем объявления по площади [x/2, x*2]
            logger.info("5️⃣ ФИЛЬТРАЦИЯ ОБЪЯВЛЕНИЙ ПО ПЛОЩАДИ")
            logger.info("-" * 80)
            
            filtered_sale = self.filter_offers_by_area(sale_offers, lot.area)
            filtered_rent = self.filter_offers_by_area(rent_offers, lot.area)
            
            test_result["cian_parsing"]["sale_offers_filtered"] = len(filtered_sale)
            test_result["cian_parsing"]["rent_offers_filtered"] = len(filtered_rent)
            
            # Ограничиваем количество для тестирования
            max_per_type = self.max_offers_per_lot // 2
            limited_sale = filtered_sale[:max_per_type]
            limited_rent = filtered_rent[:max_per_type]
            
            all_offers = limited_sale + limited_rent
            
            if not all_offers:
                logger.warning("⚠️ Нет объявлений для тестирования после фильтрации")
                test_result["success"] = True  # Лот обработан, но объявлений нет
                return test_result
            
            logger.info(f"   Для тестирования: {len(limited_sale)} продаж, {len(limited_rent)} аренд")
            
            # 6. Геокодируем каждое объявление БЕЗ нормализации
            logger.info("6️⃣ ГЕОКОДИРОВАНИЕ ОБЪЯВЛЕНИЙ БЕЗ НОРМАЛИЗАЦИИ")
            logger.info("-" * 80)
            
            test_result["geocoding_results"]["offers_total"] = len(all_offers)
            distances = []
            
            for i, offer in enumerate(all_offers, 1):
                logger.info(f"\n📍 Объявление {i}/{len(all_offers)}: {offer.id}")
                logger.info(f"   ОРИГИНАЛЬНЫЙ адрес: {offer.address}")
                logger.info(f"   Площадь: {offer.area} м² (диапазон лота: [{lot.area/2:.0f}, {lot.area*2:.0f}])")
                logger.info(f"   Цена: {offer.price:,.0f} ₽")
                logger.info(f"   Тип: {'продажа' if offer in limited_sale else 'аренда'}")
                
                # Геокодируем ОРИГИНАЛЬНЫЙ адрес объявления
                offer_coords = self.geocode_address_raw(offer.address)
                
                if offer_coords:
                    test_result["geocoding_results"]["offers_geocoded"] += 1
                    
                    # Считаем расстояние до лота
                    distance = self.calculate_distance(lot_coords, offer_coords)
                    distances.append(distance)
                    
                    offer_data = {
                        "offer_id": offer.id,
                        "offer_address_original": offer.address,
                        "offer_area": offer.area,
                        "offer_price": offer.price,
                        "offer_type": "sale" if offer in limited_sale else "rent",
                        "offer_coords": {
                            "lon": float(offer_coords[0]),
                            "lat": float(offer_coords[1])
                        },
                        "distance_km": distance,
                        "url": offer.url
                    }
                    
                    test_result["offers_with_distances"].append(offer_data)
                    
                    logger.info(f"   ✅ Координаты: {float(offer_coords[0]):.6f}, {float(offer_coords[1]):.6f}")
                    logger.info(f"   📏 Расстояние до лота: {distance:.2f} км")
                    
                    # Добавляем расстояние к объявлению
                    offer.distance_to_lot = distance
                    
                else:
                    logger.warning(f"   ❌ Геокодирование ОРИГИНАЛЬНОГО адреса не удалось")
                    test_result["errors"].append(f"Не удалось геокодировать объявление {offer.id}")
                
                # Пауза между запросами к API
                if i < len(all_offers):
                    time.sleep(0.3)
            
            # 7. Анализируем расстояния
            logger.info("7️⃣ АНАЛИЗ РАССТОЯНИЙ")
            logger.info("-" * 80)
            
            if distances:
                test_result["distance_analysis"]["distances_calculated"] = len(distances)
                test_result["distance_analysis"]["avg_distance"] = sum(distances) / len(distances)
                test_result["distance_analysis"]["min_distance"] = min(distances)
                test_result["distance_analysis"]["max_distance"] = max(distances)
                test_result["distance_analysis"]["within_1km"] = len([d for d in distances if d <= 1.0])
                test_result["distance_analysis"]["within_3km"] = len([d for d in distances if d <= 3.0])
                test_result["distance_analysis"]["within_5km"] = len([d for d in distances if d <= 5.0])
                
                logger.info(f"   📊 Статистика расстояний:")
                logger.info(f"     Среднее: {test_result['distance_analysis']['avg_distance']:.2f} км")
                logger.info(f"     Минимум: {test_result['distance_analysis']['min_distance']:.2f} км")
                logger.info(f"     Максимум: {test_result['distance_analysis']['max_distance']:.2f} км")
                logger.info(f"     В радиусе 1 км: {test_result['distance_analysis']['within_1km']}")
                logger.info(f"     В радиусе 3 км: {test_result['distance_analysis']['within_3km']}")
                logger.info(f"     В радиусе 5 км: {test_result['distance_analysis']['within_5km']}")
            
            # 8. Рассчитываем метрики лота
            logger.info("8️⃣ РАСЧЕТ МЕТРИК ЛОТА")
            logger.info("-" * 80)
            
            # Добавляем UUID лота ко всем объявлениям
            for offer in all_offers:
                offer.lot_uuid = lot.uuid
                if not hasattr(offer, 'district') or not offer.district:
                    offer.district = calculate_district(offer.address)
            
            calculate_lot_metrics(lot, limited_sale, limited_rent)
            
            logger.info(f"   💰 Рыночная цена: {getattr(lot, 'market_price_per_sqm', 0):,.0f} ₽/м²")
            logger.info(f"   💎 Капитализация: {getattr(lot, 'capitalization_rub', 0):,.0f} ₽")
            logger.info(f"   📈 Доходность: {getattr(lot, 'annual_yield_percent', 0)*100:.1f}%")
            logger.info(f"   🎯 Статус: {getattr(lot, 'status', 'unknown')}")
            
            # 9. Результат геокодирования
            test_result["geocoding_results"]["geocoding_success_rate"] = (
                test_result["geocoding_results"]["offers_geocoded"] / 
                test_result["geocoding_results"]["offers_total"] * 100
            ) if test_result["geocoding_results"]["offers_total"] > 0 else 0
            
            logger.info("9️⃣ ИТОГИ ГЕОКОДИРОВАНИЯ БЕЗ НОРМАЛИЗАЦИИ")
            logger.info("-" * 80)
            logger.info(f"   Лот геокодирован: ✅ (БЕЗ нормализации)")
            logger.info(f"   Объявлений геокодировано: {test_result['geocoding_results']['offers_geocoded']}/{test_result['geocoding_results']['offers_total']}")
            logger.info(f"   Успешность геокодирования: {test_result['geocoding_results']['geocoding_success_rate']:.1f}%")
            logger.info(f"   🔥 Режим: RAW - все адреса отправлены как есть")
            
            test_result["success"] = True
            
        except Exception as e:
            error_msg = f"Ошибка при тестировании лота {lot.id}: {e}"
            logger.error(error_msg)
            test_result["errors"].append(error_msg)
            test_result["success"] = False
        
        test_result["end_time"] = datetime.now().isoformat()
        return test_result
    
    async def run_yandex_geocoding_test(self) -> dict:
        """Запускает полный тест с Yandex геокодированием БЕЗ нормализации"""
        logger.info("🚀 ЗАПУСК ТЕСТА YANDEX GEOCODING + ЦИАН (БЕЗ НОРМАЛИЗАЦИИ)")
        logger.info("=" * 120)
        logger.info("🔥 ОСОБЕННОСТЬ: Все адреса отправляются в Yandex API как есть")
        logger.info("=" * 120)
        
        overall_result = {
            "test_name": "Yandex Geocoding + CIAN Parsing Test (RAW addresses)",
            "start_time": datetime.now().isoformat(),
            "yandex_api_key": YANDEX_API_KEY[:10] + "...",
            "geocoding_mode": "RAW - без нормализации адресов",
            "max_lots": self.max_lots,
            "max_offers_per_lot": self.max_offers_per_lot,
            "lots_tested": 0,
            "lots_successful": 0,
            "total_lot_geocoding_success": 0,
            "total_offers_found": 0,
            "total_offers_geocoded": 0,
            "overall_geocoding_success_rate": 0,
            "lot_results": [],
            "summary": {},
            "errors": []
        }
        
        try:
            # 1. Получаем лоты с торгов
            logger.info("📥 ПОЛУЧЕНИЕ ЛОТОВ С ТОРГОВ")
            all_lots = await fetch_lots(max_pages=3)
            logger.info(f"Загружено {len(all_lots)} лотов")
            
            # 2. Фильтруем лоты (приоритет проблемным адресам)
            test_lots = self.filter_lots_for_testing(all_lots)
            overall_result["lots_tested"] = len(test_lots)
            
            if not test_lots:
                logger.error("❌ Не найдено подходящих лотов для тестирования")
                overall_result["errors"].append("Не найдено подходящих лотов")
                return overall_result
            
            # 3. Тестируем каждый лот
            for i, lot in enumerate(test_lots, 1):
                logger.info(f"\n{'🔄 ЛОТ ' + str(i) + '/' + str(len(test_lots)):^120}")
                
                lot_result = await self.test_lot_with_yandex_geocoding(lot)
                overall_result["lot_results"].append(lot_result)
                
                if lot_result["success"]:
                    overall_result["lots_successful"] += 1
                
                if lot_result["geocoding_results"]["lot_geocoded"]:
                    overall_result["total_lot_geocoding_success"] += 1
                
                overall_result["total_offers_found"] += lot_result["geocoding_results"]["offers_total"]
                overall_result["total_offers_geocoded"] += lot_result["geocoding_results"]["offers_geocoded"]
                
                # Пауза между лотами
                if i < len(test_lots):
                    logger.info("⏳ Пауза 5 секунд перед следующим лотом...")
                    time.sleep(5)
            
            # 4. Общая статистика
            if overall_result["total_offers_found"] > 0:
                overall_result["overall_geocoding_success_rate"] = (
                    overall_result["total_offers_geocoded"] / 
                    overall_result["total_offers_found"] * 100
                )
            
            # 5. Генерируем итоговую сводку
            self.generate_final_summary(overall_result)
            
        except Exception as e:
            error_msg = f"Критическая ошибка теста: {e}"
            logger.error(error_msg)
            overall_result["errors"].append(error_msg)
        
        overall_result["end_time"] = datetime.now().isoformat()
        return overall_result
    
    def generate_final_summary(self, overall_result: dict):
        """Генерирует итоговую сводку теста"""
        logger.info("\n" + "=" * 120)
        logger.info("📊 ИТОГОВАЯ СВОДКА YANDEX GEOCODING TEST (БЕЗ НОРМАЛИЗАЦИИ)")
        logger.info("=" * 120)
        
        # Основная статистика
        lot_success_rate = (overall_result["lots_successful"] / 
                           overall_result["lots_tested"] * 100) if overall_result["lots_tested"] > 0 else 0
        
        lot_geocoding_rate = (overall_result["total_lot_geocoding_success"] / 
                             overall_result["lots_tested"] * 100) if overall_result["lots_tested"] > 0 else 0
        
        logger.info(f"📈 ОСНОВНАЯ СТАТИСТИКА:")
        logger.info(f"   🔥 Режим: {overall_result['geocoding_mode']}")
        logger.info(f"   Всего лотов протестировано: {overall_result['lots_tested']}")
        logger.info(f"   Лоты успешно обработаны: {overall_result['lots_successful']} ({lot_success_rate:.1f}%)")
        logger.info(f"   Лоты успешно геокодированы: {overall_result['total_lot_geocoding_success']} ({lot_geocoding_rate:.1f}%)")
        
        logger.info(f"\n🌍 СТАТИСТИКА ГЕОКОДИРОВАНИЯ:")
        logger.info(f"   Всего объявлений найдено: {overall_result['total_offers_found']}")
        logger.info(f"   Объявлений геокодировано: {overall_result['total_offers_geocoded']}")
        logger.info(f"   Успешность геокодирования: {overall_result['overall_geocoding_success_rate']:.1f}%")
        
        # Анализ расстояний
        all_distances = []
        for lot_result in overall_result["lot_results"]:
            if lot_result["success"] and lot_result["offers_with_distances"]:
                distances = [offer["distance_km"] for offer in lot_result["offers_with_distances"]]
                all_distances.extend(distances)
        
        if all_distances:
            logger.info(f"\n📏 АНАЛИЗ РАССТОЯНИЙ (всего {len(all_distances)} измерений):")
            logger.info(f"   Среднее расстояние: {sum(all_distances)/len(all_distances):.2f} км")
            logger.info(f"   Минимальное: {min(all_distances):.2f} км")
            logger.info(f"   Максимальное: {max(all_distances):.2f} км")
            logger.info(f"   В радиусе 1 км: {len([d for d in all_distances if d <= 1.0])}")
            logger.info(f"   В радиусе 3 км: {len([d for d in all_distances if d <= 3.0])}")
            logger.info(f"   В радиусе 5 км: {len([d for d in all_distances if d <= 5.0])}")
        
        # Специальный анализ проблемных адресов
        logger.info(f"\n🔍 АНАЛИЗ ПРОБЛЕМНЫХ АДРЕСОВ:")
        problematic_lot_results = []
        for lot_result in overall_result["lot_results"]:
            addr = lot_result["lot_address_original"].lower()
            if any(keyword in addr for keyword in ["егорьевск", "басманный", "мытищи", "коньково", "лыткарино"]):
                problematic_lot_results.append(lot_result)
        
        if problematic_lot_results:
            problem_success = len([r for r in problematic_lot_results if r["geocoding_results"]["lot_geocoded"]])
            logger.info(f"   Проблемных адресов протестировано: {len(problematic_lot_results)}")
            logger.info(f"   Успешно геокодировано: {problem_success}/{len(problematic_lot_results)} ({problem_success/len(problematic_lot_results)*100:.1f}%)")
        
        # Рекомендации
        logger.info(f"\n💡 РЕКОМЕНДАЦИИ:")
        
        if lot_geocoding_rate >= 90:
            logger.info("✅ Yandex Geocoding БЕЗ нормализации показывает ОТЛИЧНЫЕ результаты!")
        elif lot_geocoding_rate >= 70:
            logger.info("⚠️ Yandex Geocoding БЕЗ нормализации работает хорошо")
        else:
            logger.info("❌ Yandex Geocoding БЕЗ нормализации показывает низкие результаты")
        
        if overall_result["overall_geocoding_success_rate"] >= 80:
            logger.info("✅ Геокодирование объявлений БЕЗ нормализации работает отлично!")
        elif overall_result["overall_geocoding_success_rate"] >= 60:
            logger.info("⚠️ Геокодирование объявлений БЕЗ нормализации работает приемлемо")
        else:
            logger.info("❌ Геокодирование объявлений БЕЗ нормализации требует внимания")
        
        if all_distances:
            avg_distance = sum(all_distances) / len(all_distances)
            if avg_distance <= 3.0:
                logger.info("✅ Объявления находятся близко к лотам - БЕЗ нормализации работает!")
            elif avg_distance <= 10.0:
                logger.info("⚠️ Среднее расстояние приемлемо")
            else:
                logger.info("❌ Объявления слишком далеко от лотов")
        
        logger.info(f"\n🔥 ВЫВОД: Yandex API {'справляется' if lot_geocoding_rate >= 70 else 'испытывает трудности'} с оригинальными адресами БЕЗ нормализации")
        logger.info("=" * 120)

async def main():
    """Главная функция теста"""
    if not YANDEX_AVAILABLE:
        print("❌ Yandex Geocoder не установлен!")
        return
    
    # Создаем тестер
    tester = YandexGeocodingTester(
        max_lots=5,           # Тестируем 5 лотов
        max_offers_per_lot=10  # До 10 объявлений на лот
    )
    
    # Запускаем тест
    results = await tester.run_yandex_geocoding_test()
    
    # Сохраняем результаты
    timestamp = int(time.time())
    results_file = f"yandex_geocoding_raw_test_results_{timestamp}.json"
    
    try:
        with open(results_file, "w", encoding="utf-8") as f:
            json.dump(results, f, ensure_ascii=False, indent=2, default=str)
        
        logger.info(f"💾 Результаты сохранены в {results_file}")
    except Exception as e:
        logger.error(f"❌ Ошибка сохранения результатов: {e}")
    
    # Финальный статус
    success_rate = (results["lots_successful"] / results["lots_tested"] * 100) if results["lots_tested"] > 0 else 0
    
    if success_rate >= 80:
        logger.info("🎉 ТЕСТ БЕЗ НОРМАЛИЗАЦИИ ЗАВЕРШЕН УСПЕШНО!")
    elif success_rate >= 50:
        logger.info("⚠️ ТЕСТ БЕЗ НОРМАЛИЗАЦИИ ЗАВЕРШЕН С ПРЕДУПРЕЖДЕНИЯМИ")
    else:
        logger.error("💥 ТЕСТ БЕЗ НОРМАЛИЗАЦИИ ЗАВЕРШЕН С ОШИБКАМИ")
    
    print(f"\n📊 Итоговая успешность: {success_rate:.1f}%")
    print(f"🌍 Геокодирование БЕЗ нормализации: {results.get('overall_geocoding_success_rate', 0):.1f}%")
    print(f"📁 Подробные результаты: {results_file}")
    print(f"🔥 Режим: RAW - все адреса отправлены как есть")

if __name__ == "__main__":
    asyncio.run(main())