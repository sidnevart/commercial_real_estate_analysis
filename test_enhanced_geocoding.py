#!/usr/bin/env python3
# filepath: /Users/artemsidnev/Documents/commercial_real_estate/test_enhanced_geocoding_fixed_final.py
"""
ОКОНЧАТЕЛЬНОЕ ИСПРАВЛЕНИЕ: правильный GPT API + улучшенная логика
"""

import re
import logging
from typing import List, Optional, Tuple, Dict
import time

try:
    from geopy.geocoders import Nominatim
    from geopy.exc import GeocoderTimedOut, GeocoderServiceError
    GEOPY_AVAILABLE = True
except ImportError:
    GEOPY_AVAILABLE = False
    print("⚠️ geopy не установлен")

try:
    from core.gpt_tunnel_client import sync_chat
    GPT_AVAILABLE = True
except ImportError:
    GPT_AVAILABLE = False
    print("⚠️ GPT API недоступен")

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class FinalAddressCleaner:
    """ОКОНЧАТЕЛЬНЫЙ очиститель адресов"""
    
    def __init__(self):
        pass
    
    def extract_house_number_fixed(self, address: str) -> str:
        """Извлечение номера дома"""
        patterns = [
            r'\b(?:дом|д\.?)\s*(\d+)(?:\/\d+)?[А-Яа-я]?\b',  # дом 25, д. 25/1
            r'\b(?:корпус|корп\.?)\s*(\d+)(?:\/\d+)?[А-Яа-я]?\b',  # корпус 847
            r'\b(\d+)\/\d+[А-Яа-я]?\b',  # 3/27 -> 3
            r'\b(\d+)[А-Яа-я]?\b',       # 25Б -> 25
        ]
        
        for pattern in patterns:
            match = re.search(pattern, address)
            if match:
                return match.group(1)
        return ""
    
    def gpt_extract_street_fixed(self, address: str) -> str:
        """ИСПРАВЛЕННЫЙ GPT fallback для извлечения улицы"""
        if not GPT_AVAILABLE:
            return ""
        
        prompt = f"""Извлеки название улицы из адреса: "{address}"

ПРИМЕРЫ:
"Москва, Тверская, 12" → "Тверская"
"Москва, Ленинский проспект, 45" → "Ленинский проспект"
"Москва, проспект Мира, 150" → "проспект Мира"
"Москва, Пресненская набережная, 12" → "Пресненская набережная"
"Москва, ул. Арбат, 15" → "Арбат"
"Зеленоград, корпус 847" → ""
"Подольск, Правды, 20" → "Правды"

Если улицы нет, верни пустую строку.
Верни ТОЛЬКО название улицы без лишних слов."""
        
        try:
            # ИСПРАВЛЕНО: правильные параметры для sync_chat
            response = sync_chat(
                model="gpt-4o-mini",
                messages=[
                    {"role": "system", "content": "Ты эксперт по российским адресам. Извлекай только названия улиц."},
                    {"role": "user", "content": prompt}
                ],
                max_tokens=50
            )
            
            if response and len(response.strip()) > 0:
                result = response.strip().strip('"').strip("'")
                if result and result != "пустая строка" and len(result) > 1:
                    return result
        except Exception as e:
            print(f"   ⚠️ GPT ошибка: {e}")
        
        return ""
    
    def extract_components_final(self, address: str) -> Dict[str, str]:
        """ОКОНЧАТЕЛЬНОЕ извлечение компонентов"""
        components = {
            'region': '',
            'city': '',
            'street': '',
            'house': '',
            'settlement': ''
        }
        
        address_lower = address.lower()
        
        # 1. РЕГИОН
        if any(x in address_lower for x in ['московская область', 'обл московская', 'м.о.', 'мо,']):
            components['region'] = 'Московская область'
        elif any(x in address_lower for x in ['москва', 'г москва', 'г. москва']):
            components['region'] = 'Москва'
        
        # 2. ГОРОД/НАСЕЛЕННЫЙ ПУНКТ
        if components['region'] == 'Москва':
            components['city'] = 'Москва'
        else:
            # Города МО + Зеленоград
            mo_cities = {
                'зеленоград': 'Зеленоград',  # ИСПРАВЛЕНО: Зеленоград - это город
                'подольск': 'Подольск', 'химки': 'Химки', 'домодедово': 'Домодедово',
                'клин': 'Клин', 'руза': 'Руза', 'истра': 'Истра',
                'долгопрудный': 'Долгопрудный', 'коммунарка': 'Коммунарка',
                'мытищи': 'Мытищи', 'балашиха': 'Балашиха',
                'королёв': 'Королёв', 'люберцы': 'Люберцы', 'красногорск': 'Красногорск',
                'одинцово': 'Одинцово', 'реутов': 'Реутов', 'пушкино': 'Пушкино',
                'щёлково': 'Щёлково', 'ногинск': 'Ногинск', 'павлово-посадский': 'Павлово-Посадский',
                'солнечногорск': 'Солнечногорск', 'серпухов': 'Серпухов', 'воскресенск': 'Воскресенск',
                'раменское': 'Раменское', 'электросталь': 'Электросталь',
            }
            
            for city_key, city_name in mo_cities.items():
                if city_key in address_lower:
                    components['city'] = city_name
                    # ИСПРАВЛЕНО: Зеленоград - это Москва
                    if city_name == 'Зеленоград':
                        components['region'] = 'Москва'
                    break
        
        # 3. СЕЛА И ПОСЕЛКИ (НЕ путать с корпусами!)
        settlement_patterns = [
            r'(?:пос\.?\s+|поселок\s+)([А-Яа-яё\s\-]+?)(?:\s*,|\s*$)',
            r'(?:с\.?\s+|село\s+)([А-Яа-яё\s\-]+?)(?:\s*,|\s*$)',
            r'(?:д\.?\s+|деревня\s+)([А-Яа-яё\s\-]+?)(?:\s*,|\s*$)',
            r'(?:пгт\.?\s+)([А-Яа-яё\s\-]+?)(?:\s*,|\s*$)',
        ]
        
        for pattern in settlement_patterns:
            match = re.search(pattern, address, re.IGNORECASE)
            if match:
                settlement_name = match.group(1).strip()
                # ИСПРАВЛЕНО: не берем цифры как поселения
                if not settlement_name.isdigit():
                    components['settlement'] = settlement_name
                    break
        
        # 4. УЛИЦА - УЛУЧШЕННЫЕ ПАТТЕРНЫ
        street_found = False
        
        # Паттерн 1: Полные названия с префиксами/суффиксами
        full_street_patterns = [
            r'\b(проспект\s+[А-Яа-яё\s\-]+?)(?:\s*,|\s+д|\s+дом|\s+корпус|\s*$)',
            r'\b([А-Яа-яё\s\-]+?\s+проспект)(?:\s*,|\s+д|\s+дом|\s+корпус|\s*$)',
            r'\b(шоссе\s+[А-Яа-яё\s\-]+?)(?:\s*,|\s+д|\s+дом|\s+корпус|\s*$)',
            r'\b([А-Яа-яё\s\-]+?\s+шоссе)(?:\s*,|\s+д|\s+дом|\s+корпус|\s*$)',
            r'\b(бульвар\s+[А-Яа-яё\s\-]+?)(?:\s*,|\s+д|\s+дом|\s+корпус|\s*$)',
            r'\b([А-Яа-яё\s\-]+?\s+бульвар)(?:\s*,|\s+д|\s+дом|\s+корпус|\s*$)',
            r'\b([А-Яа-яё\s\-]+?\s+набережная)(?:\s*,|\s+д|\s+дом|\s+корпус|\s*$)',
            r'\b(набережная\s+[А-Яа-яё\s\-]+?)(?:\s*,|\s+д|\s+дом|\s+корпус|\s*$)',
        ]
        
        for pattern in full_street_patterns:
            match = re.search(pattern, address, re.IGNORECASE)
            if match:
                street_name = match.group(1).strip()
                components['street'] = street_name
                street_found = True
                break
        
        # Паттерн 2: Стандартные с префиксами
        if not street_found:
            standard_patterns = [
                r'(?:ул\.?\s+|улица\s+)([А-Яа-яё\s\-]+?)(?:\s*,|\s+д|\s+дом|\s+корпус|\s*$)',
                r'(?:пр-т\.?\s+)([А-Яа-яё\s\-]+?)(?:\s*,|\s+д|\s+дом|\s+корпус|\s*$)',
                r'(?:наб\.?\s+)([А-Яа-яё\s\-]+?)(?:\s*,|\s+д|\s+дом|\s+корпус|\s*$)',
                r'(?:б-р\.?\s+)([А-Яа-яё\s\-]+?)(?:\s*,|\s+д|\s+дом|\s+корпус|\s*$)',
                r'(?:ш\.?\s+)([А-Яа-яё\s\-]+?)(?:\s*,|\s+д|\s+дом|\s+корпус|\s*$)',
                r'(?:пер\.?\s+|переулок\s+)([А-Яа-яё\s\-]+?)(?:\s*,|\s+д|\s+дом|\s+корпус|\s*$)',
                r'(?:пр\.?\s+|проезд\s+)([А-Яа-яё\s\-]+?)(?:\s*,|\s+д|\s+дом|\s+корпус|\s*$)',
            ]
            
            for pattern in standard_patterns:
                match = re.search(pattern, address, re.IGNORECASE)
                if match:
                    street_name = match.group(1).strip()
                    components['street'] = street_name
                    street_found = True
                    break
        
        # Паттерн 3: Известные улицы БЕЗ префикса
        if not street_found:
            known_streets = [
                'Тверская', 'Арбат', 'Покровка', 'Остоженка', 'Лазурная', 'Стасовой',
                'Левонабережная', 'Солнцева', 'Правды', 'Загородная', 'Ленина', 'Мира',
                'Центральная', 'Советская', 'Коммунистическая', 'Первомайская', 'Космонавтов',
                'Сходненская', 'Митинский', 'Школьная', 'Лесная', 'Новая', 'Гагарина',
                'Пушкина', 'Лермонтова', 'Толстого', 'Чехова', 'Горького', 'Некрасова',
                'Садовая', 'Парковая', 'Молодежная', 'Рабочая', 'Заречная', 'Полевая',
                'Новогиреевская', 'Академика', 'Каргина', 'им. Цюрупы'
            ]
            
            for street in known_streets:
                pattern = rf'\b{re.escape(street)}\b(?:\s*,|\s+\d|\s*$)'
                if re.search(pattern, address, re.IGNORECASE):
                    components['street'] = street
                    street_found = True
                    break
        
        # Паттерн 4: Улицы с суффиксом
        if not street_found:
            suffix_pattern = r'\b([А-Яа-яё\s\-]+?)\s+ул\.?\s*(?:,|\s+д|\s+дом|\s+корпус|\s*$)'
            match = re.search(suffix_pattern, address, re.IGNORECASE)
            if match:
                street_name = match.group(1).strip()
                if not street_name.isdigit():  # Не берем цифры как улицы
                    components['street'] = street_name
                    street_found = True
        
        # Паттерн 5: GPT fallback
        if not street_found:
            gpt_street = self.gpt_extract_street_fixed(address)
            if gpt_street:
                components['street'] = gpt_street
                print(f"   🤖 GPT нашел улицу: '{gpt_street}'")
        
        # 5. НОМЕР ДОМА
        components['house'] = self.extract_house_number_fixed(address)
        
        return components
    
    def create_final_variants(self, address: str) -> List[str]:
        """ОКОНЧАТЕЛЬНОЕ создание вариантов"""
        components = self.extract_components_final(address)
        variants = []
        
        # Отладка
        print(f"🔍 Компоненты для '{address}':")
        print(f"   Регион: '{components['region']}'")
        print(f"   Город: '{components['city']}'")
        print(f"   Поселение: '{components['settlement']}'")
        print(f"   Улица: '{components['street']}'")
        print(f"   Дом: '{components['house']}'")
        
        # Определяем основной город
        main_city = components['city'] or components['settlement']
        if not main_city and components['region'] == 'Москва':
            main_city = 'Москва'
        
        # ПРИОРИТЕТ 1: Полный адрес
        if main_city and components['street'] and components['house']:
            variants.append(f"{main_city}, {components['street']}, {components['house']}")
        
        # ПРИОРИТЕТ 2: Город + улица
        if main_city and components['street']:
            variants.append(f"{main_city}, {components['street']}")
        
        # ПРИОРИТЕТ 3: С регионом
        if components['region'] and main_city:
            if components['street'] and components['house']:
                variants.append(f"{components['region']}, {main_city}, {components['street']}, {components['house']}")
            if components['street']:
                variants.append(f"{components['region']}, {main_city}, {components['street']}")
            # ИСПРАВЛЕНО: всегда добавляем регион + город
            variants.append(f"{components['region']}, {main_city}")
        
        # ПРИОРИТЕТ 4: Только улица + дом
        if components['street'] and components['house']:
            variants.append(f"{components['street']}, {components['house']}")
        
        # ПРИОРИТЕТ 5: Только улица
        if components['street']:
            variants.append(components['street'])
        
        # ПРИОРИТЕТ 6: Только город
        if main_city:
            variants.append(main_city)
        
        # ПРИОРИТЕТ 7: Специальные варианты для известных мест
        if 'зеленоград' in address.lower():
            variants.extend([
                'Россия, Москва, Зеленоград',
                'Зеленоград, Москва',
                'Москва, Зеленоград',
                'Зеленоград'
            ])
        
        # ПРИОРИТЕТ 8: Альтернативы с "улица"
        if components['street']:
            street = components['street']
            if 'улица' not in street.lower() and 'проспект' not in street.lower() and 'шоссе' not in street.lower():
                street_with_ul = f"улица {street}"
                if main_city and components['house']:
                    variants.append(f"{main_city}, {street_with_ul}, {components['house']}")
                if main_city:
                    variants.append(f"{main_city}, {street_with_ul}")
        
        # Удаляем дубликаты
        unique_variants = []
        for variant in variants:
            if variant and variant not in unique_variants and len(variant) > 1:
                unique_variants.append(variant)
        
        return unique_variants

class FinalGeocodingTester:
    """ОКОНЧАТЕЛЬНЫЙ тестировщик"""
    
    def __init__(self):
        self.cleaner = FinalAddressCleaner()
        self.last_successful_coords = None
        if GEOPY_AVAILABLE:
            self.geocoder = Nominatim(
                user_agent="final_test/1.0",
                timeout=30
            )
        else:
            self.geocoder = None
    
    def is_moscow_region(self, lat: float, lon: float, address_found: str) -> bool:
        """Проверка региона"""
        moscow_bbox = {
            'north': 57.0,
            'south': 53.5,
            'east': 40.5,
            'west': 35.0
        }
        
        if not (moscow_bbox['south'] <= lat <= moscow_bbox['north'] and 
                moscow_bbox['west'] <= lon <= moscow_bbox['east']):
            return False
        
        address_lower = address_found.lower()
        forbidden = [
            'беларусь', 'belarus', 'украина', 'ukraine', 'казахстан', 'kazakhstan',
            'минск', 'minsk', 'киев', 'kiev', 'витебск', 'vitebsk',
            'коми', 'республика коми', 'воркута',
        ]
        
        for forbidden_word in forbidden:
            if forbidden_word in address_lower:
                return False
        
        return True
    
    def test_geocoding_final(self, address: str) -> bool:
        """ОКОНЧАТЕЛЬНОЕ тестирование"""
        print(f"\n{'='*70}")
        print(f"🎯 ТЕСТ: '{address}'")
        print(f"{'='*70}")
        
        self.last_successful_coords = None
        variants = self.cleaner.create_final_variants(address)
        
        print(f"📝 Создано {len(variants)} вариантов:")
        for i, variant in enumerate(variants, 1):
            print(f"   {i}. '{variant}'")
        
        if not GEOPY_AVAILABLE:
            print("⚠️ geopy недоступен")
            return False
        
        for i, variant in enumerate(variants, 1):
            print(f"\n🔄 Попытка {i}/{len(variants)}: '{variant}'")
            
            try:
                location = self.geocoder.geocode(
                    variant,
                    exactly_one=True,
                    timeout=15,
                    addressdetails=True
                )
                
                if location:
                    if self.is_moscow_region(location.latitude, location.longitude, location.address):
                        print(f"   ✅ НАЙДЕНО! {location.latitude:.6f}, {location.longitude:.6f}")
                        print(f"   📍 {location.address}")
                        self.last_successful_coords = (location.latitude, location.longitude)
                        return True
                    else:
                        print(f"   ❌ ОТКЛОНЕНО: неправильный регион")
                        print(f"   📍 {location.address}")
                else:
                    print(f"   ❌ Не найден")
                    
            except Exception as e:
                print(f"   ❌ ОШИБКА: {e}")
                
            time.sleep(0.3)
        
        print(f"\n❌ ВСЕ ПОПЫТКИ НЕУДАЧНЫ")
        return False
    
    def get_last_coords(self) -> Optional[Tuple[float, float]]:
        return self.last_successful_coords

def get_test_addresses():
    """Тестовые адреса"""
    return [
        # Проблемные из логов
        "Зеленоград, корпус 847",
        "г Москва, ул Тверская, дом 7",
        "Москва, Пресненская набережная, дом 12",
        "Москва, Тверская, 12",
        "Москва, Арбат, 15",
        "Москва, Ленина, 25",
        "Москва, проспект Мира, 150",
        "Москва, Ленинский проспект, 45",
        "Московская область, г Подольск, ул Правды, дом 20",
        "Московская область, г Химки, ул Загородная, дом 4",
        "г Москва, ВАО, Перово, ул Новогиреевская, д 42",
        "г Москва муниципальный округ Басманный ул Покровка дом 42",
        "Москва, СВАО, район Останкинский, проспект Мира, 119с536",
        "обл Московская, г Домодедово, мкр Северный, ул Советская, дом 50",
        "г. Москва, ул. Ленина, д. 25",
    ]

def main():
    """Окончательное тестирование"""
    print("🎯 ОКОНЧАТЕЛЬНОЕ ТЕСТИРОВАНИЕ - ИСПРАВЛЕННЫЙ GPT + ЛОГИКА")
    print("=" * 80)
    
    addresses = get_test_addresses()
    
    print(f"📍 Тестируем {len(addresses)} адресов")
    print("=" * 80)
    
    tester = FinalGeocodingTester()
    
    successful = 0
    failed = 0
    
    for i, address in enumerate(addresses, 1):
        print(f"\n📍 АДРЕС {i}/{len(addresses)}:")
        success = tester.test_geocoding_final(address)
        if success:
            successful += 1
            coords = tester.get_last_coords()
            if coords:
                print(f"   💾 КООРДИНАТЫ: {coords[0]:.6f}, {coords[1]:.6f}")
        else:
            failed += 1
        
        time.sleep(0.5)
    
    print(f"\n{'='*80}")
    print(f"📊 ОКОНЧАТЕЛЬНАЯ СТАТИСТИКА:")
    print(f"✅ Успешно найдено: {successful}")
    print(f"❌ Не найдено: {failed}")
    if successful + failed > 0:
        success_rate = successful / (successful + failed) * 100
        print(f"📈 Процент успеха: {success_rate:.1f}%")
    
    print(f"\n🔧 ИСПРАВЛЕНИЯ:")
    print(f"✅ 1. GPT API: правильные параметры messages")
    print(f"✅ 2. Зеленоград: правильное определение как город Москвы")
    print(f"✅ 3. Корпуса: не путать с поселениями")
    print(f"✅ 4. Больше вариантов: до 10+ для каждого адреса")
    print(f"✅ 5. Специальные варианты для известных мест")

if __name__ == "__main__":
    main()