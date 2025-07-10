#!/usr/bin/env python3
# filepath: /Users/artemsidnev/Documents/commercial_real_estate/test_cascading_search.py
"""
Тестовый скрипт каскадного поиска объявлений
От конкретной улицы к району к городу
"""
import asyncio
import logging
from typing import List, Dict, Optional, Tuple
from bot.analog_search import AnalogSearchService
from parser.google_sheets import find_analogs_in_sheets, find_analogs_by_address_in_sheets  # ИСПРАВЛЕНО
from bot.message_formatter import MessageFormatter
from core.models import Offer

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class CascadingSearchService:
    """Каскадный поиск объявлений с расширением области поиска"""
    
    @staticmethod
    def extract_search_levels(address: str) -> List[Dict[str, str]]:
        """
        Извлекает уровни поиска из адреса (от конкретного к общему)
        """
        levels = []
        
        # Уровень 1: Точная улица
        if any(keyword in address.lower() for keyword in ['ул ', 'улица', 'ш ', 'шоссе', 'пр-т', 'проспект', 'наб', 'набережная']):
            import re
            
            # Паттерны для улиц
            street_patterns = [
                r'ул\s+([А-Яа-яёЁ\s]+?)(?:,|\s+дом|\s+д\.|\s+\d|$)',
                r'улица\s+([А-Яа-яёЁ\s]+?)(?:,|\s+дом|\s+д\.|\s+\d|$)',
                r'ш\s+([А-Яа-яёЁ\s]+?)(?:,|\s+дом|\s+д\.|\s+\d|$)',
                r'шоссе\s+([А-Яа-яёЁ\s]+?)(?:,|\s+дом|\s+д\.|\s+\d|$)',
                r'пр-т\s+([А-Яа-яёЁ\s]+?)(?:,|\s+дом|\s+д\.|\s+\d|$)',
                r'проспект\s+([А-Яа-яёЁ\s]+?)(?:,|\s+дом|\s+д\.|\s+\d|$)',
            ]
            
            street_name = None
            for pattern in street_patterns:
                match = re.search(pattern, address, re.IGNORECASE)
                if match:
                    street_name = match.group(1).strip()
                    break
            
            if street_name:
                levels.append({
                    'level': 1,
                    'type': 'street',
                    'name': street_name,
                    'search_query': street_name,
                    'description': f'Улица: {street_name}'
                })
        
        # Уровень 2: Район/округ
        if 'округ' in address.lower():
            import re
            district_match = re.search(r'округ\s+([А-Яа-яёЁ\s]+?)(?:,|$)', address, re.IGNORECASE)
            if district_match:
                district_name = district_match.group(1).strip()
                levels.append({
                    'level': 2,
                    'type': 'district',
                    'name': district_name,
                    'search_query': district_name,
                    'description': f'Округ: {district_name}'
                })
        
        # Уровень 3: Город
        if 'москва' in address.lower():
            levels.append({
                'level': 3,
                'type': 'city',
                'name': 'Москва',
                'search_query': 'Москва',
                'description': 'Город: Москва'
            })
        elif 'московская область' in address.lower() or 'мо' in address.lower():
            levels.append({
                'level': 3,
                'type': 'region',
                'name': 'Московская область',
                'search_query': 'Московская область',
                'description': 'Регион: Московская область'
            })
        
        return levels
    
    @staticmethod
    async def search_by_level(level: Dict[str, str], lot_uuid: str = None, radius_km: float = 3.0) -> List[Offer]:
        """
        Поиск объявлений на конкретном уровне
        """
        logger.info(f"🔍 Поиск на уровне {level['level']}: {level['description']}")
        
        offers = []
        
        try:
            if level['type'] == 'street':
                # ИСПРАВЛЕНО: Поиск по улице в Google Sheets
                logger.info(f"   Ищем по улице '{level['name']}' в Google Sheets...")
                
                # Используем поиск по адресу, включающему название улицы
                street_search_query = f"Москва, {level['name']}"
                street_offers = find_analogs_by_address_in_sheets(street_search_query, radius_km)
                
                # Устанавливаем тип для каждого объявления
                for offer in street_offers:
                    # Определяем тип по URL или другим признакам
                    if hasattr(offer, 'url') and offer.url and 'rent' in offer.url.lower():
                        offer.type = 'rent'
                    else:
                        offer.type = 'sale'  # По умолчанию
                    offers.append(offer)
                
                logger.info(f"   📊 Найдено по улице: {len(street_offers)} объявлений")
            
            elif level['type'] == 'district':
                # Поиск по району
                logger.info(f"   Ищем по району '{level['name']}'...")
                
                # Можно использовать поиск по адресу с названием района
                district_offers = await AnalogSearchService.find_analogs_for_address(
                    f"Москва, {level['name']}", 
                    radius_km * 2  # Увеличиваем радиус для района
                )
                
                offers.extend(district_offers)
                logger.info(f"   📊 Найдено по району: {len(district_offers)} объявлений")
            
            elif level['type'] in ['city', 'region']:
                # Поиск по городу/региону
                logger.info(f"   Ищем по {level['type']}: '{level['name']}'...")
                
                city_offers = await AnalogSearchService.find_analogs_for_address(
                    level['name'], 
                    radius_km * 5  # Еще больше увеличиваем радиус
                )
                
                offers.extend(city_offers)
                logger.info(f"   📊 Найдено по {level['type']}: {len(city_offers)} объявлений")
        
        except Exception as e:
            logger.error(f"   ❌ Ошибка поиска на уровне {level['level']}: {e}")
        
        # Дедупликация по ID
        unique_offers = {}
        for offer in offers:
            if offer.id not in unique_offers:
                unique_offers[offer.id] = offer
        
        result = list(unique_offers.values())
        logger.info(f"   ✅ Уровень {level['level']} завершен: {len(result)} уникальных объявлений")
        
        return result
    
    @staticmethod
    async def cascading_search(address: str, lot_uuid: str = None, 
                             min_offers: int = 5, max_offers: int = 20, 
                             radius_km: float = 3.0) -> Tuple[List[Offer], List[str]]:
        """
        Каскадный поиск с расширением области
        
        Returns:
            Tuple[List[Offer], List[str]]: (найденные объявления, лог поиска)
        """
        logger.info(f"🚀 КАСКАДНЫЙ ПОИСК для адреса: {address}")
        
        # Извлекаем уровни поиска
        levels = CascadingSearchService.extract_search_levels(address)
        
        if not levels:
            logger.warning("❌ Не удалось извлечь уровни поиска из адреса")
            return [], ["❌ Не удалось определить уровни поиска"]
        
        logger.info(f"📋 Определено уровней поиска: {len(levels)}")
        for level in levels:
            logger.info(f"   {level['level']}. {level['description']}")
        
        all_offers = []
        search_log = []
        
        # Поиск по уровням
        for level in levels:
            search_log.append(f"🔍 Уровень {level['level']}: {level['description']}")
            
            level_offers = await CascadingSearchService.search_by_level(
                level, lot_uuid, radius_km
            )
            
            if level_offers:
                search_log.append(f"   ✅ Найдено: {len(level_offers)} объявлений")
                all_offers.extend(level_offers)
                
                # Проверяем достаточно ли объявлений
                unique_count = len({offer.id for offer in all_offers})
                search_log.append(f"   📊 Всего уникальных: {unique_count}")
                
                if unique_count >= min_offers:
                    search_log.append(f"   🎯 Достигнуто минимальное количество ({min_offers}), останавливаем поиск")
                    break
            else:
                search_log.append(f"   ❌ Ничего не найдено")
                
            # Если это не последний уровень и мало объявлений - продолжаем
            if level != levels[-1]:
                search_log.append(f"   ⬇️ Расширяем область поиска...")
        
        # Финальная дедупликация
        unique_offers = {}
        for offer in all_offers:
            if offer.id not in unique_offers:
                unique_offers[offer.id] = offer
        
        final_offers = list(unique_offers.values())
        
        # Ограничиваем количество
        if len(final_offers) > max_offers:
            final_offers = final_offers[:max_offers]
            search_log.append(f"✂️ Ограничено до {max_offers} объявлений")
        
        search_log.append(f"🎉 ИТОГО: {len(final_offers)} объявлений")
        
        return final_offers, search_log

# Остальной код остается без изменений...
async def test_cascading_search():
    """Тестирует каскадный поиск на реальном адресе"""
    
    print("=" * 80)
    print("🧪 ТЕСТ КАСКАДНОГО ПОИСКА ОБЪЯВЛЕНИЙ")
    print("=" * 80)
    print()
    
    # Тестовый адрес
    test_address = "г Москва, вн.тер.г. муниципальный округ Сокол, ш Волоколамское, дом 6"
    
    print(f"📍 Тестовый адрес: {test_address}")
    print()
    
    try:
        # 1. Анализ уровней поиска
        print("1️⃣ АНАЛИЗ УРОВНЕЙ ПОИСКА")
        print("-" * 50)
        
        levels = CascadingSearchService.extract_search_levels(test_address)
        
        if levels:
            print(f"✅ Извлечено {len(levels)} уровней:")
            for level in levels:
                print(f"   {level['level']}. {level['description']} (тип: {level['type']})")
                print(f"      Поисковый запрос: '{level['search_query']}'")
        else:
            print("❌ Не удалось извлечь уровни поиска")
            return
        
        print()
        
        # 2. Каскадный поиск
        print("2️⃣ ВЫПОЛНЕНИЕ КАСКАДНОГО ПОИСКА")
        print("-" * 50)
        
        offers, search_log = await CascadingSearchService.cascading_search(
            address=test_address,
            min_offers=3,
            max_offers=15,
            radius_km=3.0
        )
        
        # Выводим лог поиска
        print("📋 ЛОГ ПОИСКА:")
        for log_entry in search_log:
            print(f"   {log_entry}")
        
        print()
        
        # 3. Анализ результатов
        print("3️⃣ АНАЛИЗ РЕЗУЛЬТАТОВ")
        print("-" * 50)
        
        if offers:
            print(f"✅ Найдено {len(offers)} объявлений")
            
            # Статистика по типам
            sale_offers = [o for o in offers if getattr(o, 'type', 'sale') == 'sale']
            rent_offers = [o for o in offers if getattr(o, 'type', 'rent') == 'rent']
            
            print(f"   📊 Продажа: {len(sale_offers)} объявлений")
            print(f"   📊 Аренда: {len(rent_offers)} объявлений")
            
            # Показываем первые 3 объявления
            print(f"\n📝 Первые 3 объявления:")
            for i, offer in enumerate(offers[:3], 1):
                offer_type = getattr(offer, 'type', 'unknown')
                print(f"   {i}. [{offer_type.upper()}] {offer.address}")
                print(f"      Площадь: {offer.area} м², Цена: {offer.price:,.0f} ₽")
                if hasattr(offer, 'distance_to_lot') and offer.distance_to_lot:
                    print(f"      Расстояние: {offer.distance_to_lot:.1f} км")
                if hasattr(offer, 'url') and offer.url:
                    print(f"      URL: {offer.url}")
                print()
            
            # 4. Форматированный вывод
            print("4️⃣ ФОРМАТИРОВАННЫЙ СПИСОК АНАЛОГОВ")
            print("-" * 50)
            
            try:
                formatted_message = MessageFormatter.format_analogs_list(offers)
                print(formatted_message)
            except Exception as e:
                print(f"❌ Ошибка форматирования: {e}")
            
        else:
            print("❌ Объявления не найдены")
            print("\n💡 Возможные причины:")
            print("   • Нет данных в Google Sheets для этого адреса")
            print("   • Проблемы с геокодированием")
            print("   • Слишком специфичный адрес")
        
        print()
        
        # 5. Сравнение с обычным поиском
        print("5️⃣ СРАВНЕНИЕ С ОБЫЧНЫМ ПОИСКОМ")
        print("-" * 50)
        
        try:
            regular_offers = await AnalogSearchService.find_analogs_for_address(
                test_address, 3.0
            )
            
            print(f"🔍 Обычный поиск: {len(regular_offers)} объявлений")
            print(f"🚀 Каскадный поиск: {len(offers)} объявлений")
            
            improvement = len(offers) - len(regular_offers)
            if improvement > 0:
                print(f"📈 Улучшение: +{improvement} объявлений ({improvement/max(len(regular_offers), 1)*100:.1f}%)")
            elif improvement < 0:
                print(f"📉 Уменьшение: {improvement} объявлений")
            else:
                print("📊 Результаты одинаковые")
                
        except Exception as e:
            print(f"❌ Ошибка сравнения: {e}")
        
        print()
        
        # 6. Рекомендации
        print("6️⃣ РЕКОМЕНДАЦИИ")
        print("-" * 50)
        
        if len(offers) >= 5:
            print("✅ Каскадный поиск работает эффективно!")
            print("   Достаточно объявлений для анализа")
        elif len(offers) >= 1:
            print("⚠️ Каскадный поиск работает частично")
            print("   Найдены объявления, но мало для полного анализа")
            print("   Рекомендуется увеличить радиус поиска")
        else:
            print("❌ Каскадный поиск неэффективен для данного адреса")
            print("   Возможно, нужно добавить больше источников данных")
        
        print()
        print("🎯 ТЕСТ ЗАВЕРШЕН!")
        
    except Exception as e:
        logger.error(f"Ошибка в тесте: {e}")
        import traceback
        print(f"Трейсбек: {traceback.format_exc()}")

async def test_manual_levels():
    """Тестирует поиск по отдельным уровням вручную"""
    
    print("\n" + "=" * 80)
    print("🔧 РУЧНОЕ ТЕСТИРОВАНИЕ УРОВНЕЙ ПОИСКА")
    print("=" * 80)
    print()
    
    test_address = "г Москва, вн.тер.г. муниципальный округ Сокол, ш Волоколамское, дом 6"
    
    # Тестируем каждый уровень отдельно
    manual_levels = [
        {
            'level': 1,
            'type': 'street',
            'name': 'Волоколамское',
            'search_query': 'Волоколамское',
            'description': 'Шоссе: Волоколамское'
        },
        {
            'level': 2,
            'type': 'district',
            'name': 'Сокол',
            'search_query': 'Сокол',
            'description': 'Округ: Сокол'
        },
        {
            'level': 3,
            'type': 'city',
            'name': 'Москва',
            'search_query': 'Москва',
            'description': 'Город: Москва'
        }
    ]
    
    for level in manual_levels:
        print(f"🔍 ТЕСТ УРОВНЯ {level['level']}: {level['description']}")
        print("-" * 60)
        
        try:
            offers = await CascadingSearchService.search_by_level(level, radius_km=5.0)
            
            if offers:
                print(f"✅ Найдено {len(offers)} объявлений")
                
                # Показываем первое объявление
                if offers:
                    first = offers[0]
                    print(f"   Пример: {first.address}")
                    print(f"   Площадь: {first.area} м², Цена: {first.price:,.0f} ₽")
            else:
                print("❌ Объявления не найдены")
                
        except Exception as e:
            print(f"❌ Ошибка: {e}")
        
        print()

if __name__ == "__main__":
    asyncio.run(test_cascading_search())
    asyncio.run(test_manual_levels())