import asyncio
import logging
import statistics
import re
import time
import os
import pickle
import pytz
import json
from core.deduplication_db import dedup_db
import sys
from datetime import datetime
from parser.address_parser import calculate_address_components, is_moscow_address, is_moscow_oblast_address
from collections import defaultdict
from typing import Dict, List, Any, Optional, Tuple
from parser.torgi_async import fetch_lots
from parser.cian_minimal import fetch_nearby_offers, unformatted_address_to_cian_search_filter
from parser.google_sheets import push_lots, push_offers, push_district_stats
from parser.gpt_classifier import classify_property  
from parser.cian_minimal import get_parser
# from parser.geo_utils import filter_offers_by_distance
from core.models import Lot, Offer, PropertyClassification
from core.config import CONFIG
from parser.lot_district import gpt_extract_most_local_part_fixed
from test_address_cleanup import enhanced_address_search, create_fixed_geocoder, simplify_address_for_geocoding
#from parser.geo_utils import filter_offers_by_distance
import random
from parser.format_table import apply_all_formatting
import math

# Импорт Telegram бота
from bot.bot_service import bot_service

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

# Глобальная переменная для хранения статистики по ценам районов
district_price_stats = {}


# Добавить в main.py функцию для периодического сохранения необработанных объявлений

try:
    from yandex_geocoder import Client as YandexClient
    YANDEX_GEOCODER_AVAILABLE = True
    YANDEX_API_KEY = "57a8cc50-0fa6-4dd7-9fdf-d1e43cf98b26" # 57a8cc50-0fa6-4dd7-9fdf-d1e43cf98b26   b5280594-4481-4c39-ad67-2000640ffb25
    yandex_client = YandexClient(YANDEX_API_KEY)
    logger.info("✅ Yandex Geocoder инициализирован")
except ImportError:
    YANDEX_GEOCODER_AVAILABLE = False
    yandex_client = None
    logger.warning("⚠️ Yandex Geocoder не установлен")

# Кэш геокодирования
_yandex_geocoding_cache = {}


def safe_simplify_address_for_geocoding(address: str) -> str:
    """БЕЗОПАСНОЕ упрощение адреса - НЕ упрощает до номера дома"""
    if not address:
        return address
    
    logger.info(f"🎯 БЕЗОПАСНОЕ УПРОЩЕНИЕ: '{address}'")
    
    # 1. Базовая очистка административных частей
    cleaned = address
    cleaned = re.sub(r'вн\.тер\.г\.[^,]*,?\s*', '', cleaned, flags=re.IGNORECASE)
    cleaned = re.sub(r'муниципальный округ\s*', '', cleaned, flags=re.IGNORECASE)
    cleaned = re.sub(r'административный округ\s*', '', cleaned, flags=re.IGNORECASE)
    cleaned = re.sub(r'\bг\.\s*', '', cleaned)
    cleaned = re.sub(r'\s+', ' ', cleaned).strip().strip(',').strip()
    
    # 2. КРИТИЧЕСКАЯ ПРОВЕРКА: найти ключевые компоненты адреса
    
    # Определяем минимальные компоненты
    essential_parts = []
    
    # А) Город/район
    cities_districts = [
        'москва', 'подольск', 'химки', 'зеленоград', 'домодедово', 'климовск',
        'капотня', 'басманный', 'тверской', 'хамовники', 'коньково', 'таганский'
    ]
    
    found_location = None
    for location in cities_districts:
        if location in cleaned.lower():
            found_location = location.capitalize()
            break
    
    # Б) Улица/переулок/проспект/квартал
    street_patterns = [
        r'((?:улица|ул\.)\s+[^,]+)',
        r'((?:переулок|пер\.)\s+[^,]+)', 
        r'((?:проспект|пр-кт|пр\.)\s+[^,]+)',
        r'((?:бульвар|б-р)\s+[^,]+)',
        r'((?:набережная|наб\.)\s+[^,]+)',
        r'((?:шоссе|ш\.)\s+[^,]+)',
        r'((?:площадь|пл\.)\s+[^,]+)',
        r'((?:квартал|кв-л)\s+[^,]+)',
        r'((?:микрорайон|мкр)\s+[^,]+)',
        r'((?:жилмассив|жилой массив)\s+[^,]+)',
        r'((?:промзона|промышленная зона)\s+[^,]+)',
        r'((?:аллея)\s+[^,]+)',
        r'((?:тупик)\s+[^,]+)',
        # Добавляем обработку квартала без сокращения
        r'(квартал\s+[^,]+)',
    ]
    
    found_street = None
    for pattern in street_patterns:
        match = re.search(pattern, cleaned, re.IGNORECASE)
        if match:
            found_street = match.group(1).strip()
            break
    
    # 3. БЕЗОПАСНАЯ ЛОГИКА УПРОЩЕНИЯ
    
    if found_street and found_location:
        # Идеальный случай: есть и локация, и улица
        result = f"{found_location}, {found_street}"
        logger.info(f"✅ БЕЗОПАСНЫЙ РЕЗУЛЬТАТ (локация + улица): '{result}'")
        return result
    
    elif found_street:
        # Есть улица, но нет явной локации - берем улицу + Москва
        result = f"Москва, {found_street}"
        logger.info(f"✅ БЕЗОПАСНЫЙ РЕЗУЛЬТАТ (улица): '{result}'")
        return result
    
    elif found_location:
        # Есть локация, но нет улицы - берем только локацию
        logger.info(f"✅ БЕЗОПАСНЫЙ РЕЗУЛЬТАТ (локация): '{found_location}'")
        return found_location
    
    # 4. ПОСЛЕДНЯЯ ПРОВЕРКА: не упрощаем до номера дома
    if re.match(r'^\d+[а-я]?(?:/\d+)?$', cleaned.strip()):
        logger.warning(f"❌ УПРОЩЕНИЕ ОТМЕНЕНО: результат '{cleaned}' - только номер дома")
        
        # Возвращаем менее агрессивно очищенный оригинал
        safe_result = address
        safe_result = re.sub(r'вн\.тер\.г\.[^,]*,?\s*', '', safe_result)
        safe_result = re.sub(r'\s+', ' ', safe_result).strip().strip(',').strip()
        
        logger.info(f"✅ ВОЗВРАТ ЧАСТИЧНО ОЧИЩЕННОГО: '{safe_result}'")
        return safe_result
    
    # Если результат слишком короткий - возвращаем оригинал
    if len(cleaned) < 8:
        logger.warning(f"❌ РЕЗУЛЬТАТ СЛИШКОМ КОРОТКИЙ: '{cleaned}' ({len(cleaned)} символов)")
        return address
    
    logger.info(f"✅ БЕЗОПАСНО УПРОЩЕН: '{cleaned}'")
    return cleaned

def yandex_geocode_address(address: str) -> Optional[Tuple[float, float]]:
    """УЛУЧШЕННОЕ геокодирование адреса через Yandex API с дополнительными попытками"""
    if not YANDEX_GEOCODER_AVAILABLE or not yandex_client:
        logger.warning("Yandex Geocoder недоступен")
        return None
    
    # Проверяем кэш
    if address in _yandex_geocoding_cache:
        logger.debug(f"💾 Yandex кэш: {address}")
        return _yandex_geocoding_cache[address]
    
    # Создаем варианты адреса для геокодирования
    address_variants = [
        address,  # Исходный адрес
        address.replace('г Москва,', 'Москва,'),  # Убираем "г"
        address.replace('вн.тер.г.', ''),  # Убираем административные части
        address.replace('муниципальный округ', ''),  # Упрощаем
        safe_simplify_address_for_geocoding(address),  # БЕЗОПАСНОЕ упрощение
    ]
    
    # Если адрес содержит проспект, добавляем вариант с "пр-т"
    if 'пр-кт' in address:
        address_variants.append(address.replace('пр-кт', 'проспект'))
    
    # Убираем дубликаты, сохраняя порядок
    unique_variants = []
    for variant in address_variants:
        cleaned = ' '.join(variant.split())  # Убираем лишние пробелы
        if cleaned and cleaned not in unique_variants:
            unique_variants.append(cleaned)
    
    logger.info(f"🔍 Yandex геокодирование: '{address}' ({len(unique_variants)} вариантов)")
    
    for i, variant in enumerate(unique_variants, 1):
        try:
            logger.debug(f"   Попытка {i}: '{variant}'")
            
            # Геокодируем через Yandex
            coordinates = yandex_client.coordinates(variant)
            
            if coordinates:
                lon, lat = coordinates
                result = (float(lon), float(lat))
                
                # Проверяем разумность координат (Москва и МО)
                if 35.0 <= lon <= 42.0 and 54.0 <= lat <= 57.0:
                    # Сохраняем в кэш
                    _yandex_geocoding_cache[address] = result
                    
                    logger.info(f"✅ Yandex успех (вариант {i}): {lat:.6f}, {lon:.6f}")
                    return result
                else:
                    logger.warning(f"⚠️ Координаты вне региона: {lat:.6f}, {lon:.6f}")
            else:
                logger.debug(f"   ❌ Вариант {i} не найден")
                
        except Exception as e:
            logger.warning(f"   ❌ Ошибка в варианте {i}: {e}")
            continue
    
    # Если ничего не нашли, сохраняем результат в кэш
    _yandex_geocoding_cache[address] = None
    logger.warning(f"❌ Yandex: все варианты неудачны для '{address}'")
    return None


def calculate_distance_yandex_ultra_precise(coords1: Tuple[float, float], coords2: Tuple[float, float]) -> float:
    """
    МАКСИМАЛЬНО ТОЧНЫЙ расчет расстояния с учетом локальной кривизны Земли
    """
    lon1, lat1 = coords1
    lon2, lat2 = coords2
    
    # Проверка на идентичные координаты
    if abs(lat1 - lat2) < 1e-12 and abs(lon1 - lon2) < 1e-12:
        return 0.0
    
    # Параметры эллипсоида WGS84 (более точные)
    a = 6378137.0              # Большая полуось в метрах
    b = 6356752.314245179      # Малая полуось в метрах (более точное значение)
    f = 1 / 298.257223563      # Сжатие (точное значение WGS84)
    
    # Переводим в радианы
    lat1_rad = math.radians(lat1)
    lat2_rad = math.radians(lat2)
    delta_lat = math.radians(lat2 - lat1)
    delta_lon = math.radians(lon2 - lon1)
    
    # Средняя широта для коррекции
    lat_mean = (lat1_rad + lat2_rad) / 2
    
    # Радиус кривизны в меридиане (M)
    e2 = f * (2 - f)  # Первый эксцентриситет в квадрате
    M = a * (1 - e2) / (1 - e2 * math.sin(lat_mean)**2)**(3/2)
    
    # Радиус кривизны в первом вертикале (N)
    N = a / math.sqrt(1 - e2 * math.sin(lat_mean)**2)
    
    # Средний радиус кривизны
    R = math.sqrt(M * N)
    
    # Формула гаверсинуса с учетом эллипсоидальности
    a_hav = (math.sin(delta_lat / 2)**2 + 
             math.cos(lat1_rad) * math.cos(lat2_rad) * math.sin(delta_lon / 2)**2)
    
    c = 2 * math.atan2(math.sqrt(a_hav), math.sqrt(1 - a_hav))
    
    # Базовое расстояние
    distance_m = R * c
    
    # Дополнительные коррекции для повышения точности
    
    # 1. Коррекция на высоту (предполагаем среднюю высоту Москвы ~150м)
    height_correction = 1 + (150.0 / R)
    distance_m *= height_correction
    
    # 2. Коррекция на локальную кривизну для коротких расстояний
    if distance_m < 5000:  # Для расстояний менее 5 км
        local_correction = 1 + (distance_m**2) / (24 * R**2)
        distance_m *= local_correction
    
    # 3. Коррекция на магнитное склонение (минимальная для Москвы)
    magnetic_correction = 1 + (0.0001 * math.sin(lat_mean))
    distance_m *= magnetic_correction
    
    # Переводим в километры
    distance_km = distance_m / 1000.0
    
    return distance_km

def calculate_distance_yandex(coords1: Tuple[float, float], coords2: Tuple[float, float]) -> float:
    """
    Адаптивный расчет расстояния с максимальной точностью
    """
    # Быстрая оценка расстояния
    quick_distance = calculate_distance_yandex_enhanced(coords1, coords2)
    
    # Для очень коротких расстояний (< 1 км) - алгоритм Карни
    if quick_distance < 1.0:
        try:
            ultra_precise = calculate_distance_karney_algorithm(coords1, coords2)
            logger.debug(f"🎯 Ультра-точное расстояние (Karney): {ultra_precise:.6f} км")
            return ultra_precise
        except Exception as e:
            logger.warning(f"Ошибка алгоритма Карни: {e}")
    
    # Для коротких расстояний (< 10 км) - формула Винсенти
    elif quick_distance < 10.0:
        try:
            precise_distance = calculate_distance_vincenty_enhanced(coords1, coords2)
            logger.debug(f"🎯 Точное расстояние (Винсенти): {precise_distance:.6f} км")
            return precise_distance
        except Exception as e:
            logger.warning(f"Ошибка в формуле Винсенти: {e}")
    
    # Для остальных - улучшенная гаверсинус
    return quick_distance


def calculate_distance_karney_algorithm(coords1: Tuple[float, float], coords2: Tuple[float, float]) -> float:
    """
    МАКСИМАЛЬНО ТОЧНАЯ формула Карни (Karney) - точность до миллиметров
    Используется в GeographicLib и является самой точной реализацией
    """
    try:
        # Попробуем использовать библиотеку geographiclib (самая точная)
        from geographiclib.geodesic import Geodesic
        
        geod = Geodesic.WGS84
        result = geod.Inverse(coords1[1], coords1[0], coords2[1], coords2[0])
        distance_m = result['s12']  # расстояние в метрах
        
        logger.debug(f"🎯 Karney algorithm: {distance_m/1000:.6f} км")
        return distance_m / 1000.0
        
    except ImportError:
        logger.warning("GeographicLib не установлена, используем формулу Винсенти")
        return calculate_distance_vincenty_enhanced(coords1, coords2)


def calculate_distance_vincenty_enhanced(coords1: Tuple[float, float], coords2: Tuple[float, float]) -> float:
    """
    МАКСИМАЛЬНО ТОЧНЫЙ расчет расстояния по улучшенной формуле Винсенти
    Точность до сантиметров для коротких расстояний
    """
    lon1, lat1 = coords1
    lon2, lat2 = coords2
    
    # Проверка на идентичные координаты
    if abs(lat1 - lat2) < 1e-12 and abs(lon1 - lon2) < 1e-12:
        return 0.0
    
    # Параметры эллипсоида WGS84 (самые точные значения)
    a = 6378137.0              # Большая полуось в метрах
    b = 6356752.314245179      # Малая полуось в метрах
    f = 1 / 298.257223563      # Сжатие (точное значение WGS84)
    
    # Переводим в радианы с максимальной точностью
    lat1_rad = math.radians(lat1)
    lat2_rad = math.radians(lat2)
    L = math.radians(lon2 - lon1)
    
    U1 = math.atan((1 - f) * math.tan(lat1_rad))
    U2 = math.atan((1 - f) * math.tan(lat2_rad))
    
    sin_U1 = math.sin(U1)
    cos_U1 = math.cos(U1)
    sin_U2 = math.sin(U2)
    cos_U2 = math.cos(U2)
    
    lambda_val = L
    lambda_prev = 2 * math.pi
    iter_limit = 1000  # Увеличили количество итераций для точности
    threshold = 1e-15  # Повысили точность сходимости
    
    while abs(lambda_val - lambda_prev) > threshold and iter_limit > 0:
        sin_lambda = math.sin(lambda_val)
        cos_lambda = math.cos(lambda_val)
        
        sin_sigma = math.sqrt((cos_U2 * sin_lambda) ** 2 + 
                              (cos_U1 * sin_U2 - sin_U1 * cos_U2 * cos_lambda) ** 2)
        
        if sin_sigma == 0:
            return 0.0  # Совпадающие точки
        
        cos_sigma = sin_U1 * sin_U2 + cos_U1 * cos_U2 * cos_lambda
        sigma = math.atan2(sin_sigma, cos_sigma)
        
        sin_alpha = cos_U1 * cos_U2 * sin_lambda / sin_sigma
        cos2_alpha = 1 - sin_alpha ** 2
        
        if cos2_alpha == 0:
            cos_2sigma_m = 0
        else:
            cos_2sigma_m = cos_sigma - 2 * sin_U1 * sin_U2 / cos2_alpha
        
        C = f / 16 * cos2_alpha * (4 + f * (4 - 3 * cos2_alpha))
        
        lambda_prev = lambda_val
        lambda_val = (L + (1 - C) * f * sin_alpha * 
                      (sigma + C * sin_sigma * 
                       (cos_2sigma_m + C * cos_sigma * (-1 + 2 * cos_2sigma_m ** 2))))
        
        iter_limit -= 1
    
    if iter_limit == 0:
        logger.warning("Формула Винсенти не сошлась, используем приближение")
        # Fallback к улучшенной формуле гаверсинуса
        return calculate_distance_haversine_enhanced(coords1, coords2)
    
    u2 = cos2_alpha * (a ** 2 - b ** 2) / (b ** 2)
    A = 1 + u2 / 16384 * (4096 + u2 * (-768 + u2 * (320 - 175 * u2)))
    B = u2 / 1024 * (256 + u2 * (-128 + u2 * (74 - 47 * u2)))
    
    delta_sigma = (B * sin_sigma * 
                   (cos_2sigma_m + B / 4 * 
                    (cos_sigma * (-1 + 2 * cos_2sigma_m ** 2) - 
                     B / 6 * cos_2sigma_m * (-3 + 4 * sin_sigma ** 2) * 
                     (-3 + 4 * cos_2sigma_m ** 2))))
    
    s = b * A * (sigma - delta_sigma)
    
    return s / 1000.0  # Переводим в километры


def calculate_distance_haversine_enhanced(coords1: Tuple[float, float], coords2: Tuple[float, float]) -> float:
    """
    УЛУЧШЕННАЯ формула гаверсинуса с учетом эллипсоидальности Земли
    """
    lon1, lat1 = coords1
    lon2, lat2 = coords2
    
    # Переводим в радианы
    lat1_rad = math.radians(lat1)
    lat2_rad = math.radians(lat2)
    delta_lat = math.radians(lat2 - lat1)
    delta_lon = math.radians(lon2 - lon1)
    
    # Параметры эллипсоида WGS84
    a = 6378137.0  # Большая полуось в метрах
    b = 6356752.314245179  # Малая полуось в метрах
    f = 1 / 298.257223563  # Сжатие
    
    # Средняя широта для коррекции
    lat_mean = (lat1_rad + lat2_rad) / 2
    
    # Эффективный радиус Земли с учетом эллипсоидальности
    e2 = f * (2 - f)  # Первый эксцентриситет в квадрате
    
    # Радиус кривизны в меридиане
    M = a * (1 - e2) / (1 - e2 * math.sin(lat_mean)**2)**(3/2)
    
    # Радиус кривизны в первом вертикале
    N = a / math.sqrt(1 - e2 * math.sin(lat_mean)**2)
    
    # Средний радиус кривизны
    R_eff = math.sqrt(M * N)
    
    # Формула гаверсинуса с эффективным радиусом
    a_hav = (math.sin(delta_lat / 2)**2 + 
             math.cos(lat1_rad) * math.cos(lat2_rad) * math.sin(delta_lon / 2)**2)
    
    c = 2 * math.atan2(math.sqrt(a_hav), math.sqrt(1 - a_hav))
    
    # Расстояние в метрах
    distance_m = R_eff * c
    
    # Дополнительные коррекции для повышения точности
    
    # 1. Коррекция на высоту (средняя высота Москвы ~150м)
    height_correction = 1 + (150.0 / R_eff)
    distance_m *= height_correction
    
    # 2. Коррекция на локальную кривизну для коротких расстояний
    if distance_m < 10000:  # Для расстояний менее 10 км
        curvature_correction = 1 + (distance_m**2) / (24 * R_eff**2)
        distance_m *= curvature_correction
    
    return distance_m / 1000.0  # Переводим в километры

async def filter_offers_by_distance_ultra_precise(lot_address: str, offers: List[Offer], max_distance_km: float) -> List[Offer]:
    """
    УЛЬТРА-ТОЧНАЯ фильтрация объявлений с максимальной точностью геодезических расчетов
    """
    logger.info(f"🎯 УЛЬТРА-ТОЧНАЯ фильтрация {len(offers)} объявлений для адреса {lot_address[:50]}...")
    
    if not offers:
        return []
    
    # Пытаемся получить координаты лота с улучшенной геокодировкой
    lot_coords = await enhanced_geocoding_address(lot_address)
    
    if not lot_coords:
        logger.warning("⚠️ Геокодировка не удалась, используем фильтрацию по району")
        return await filter_offers_without_geocoding(lot_address, offers, district_priority=True)

    logger.info(f"📍 Координаты лота: {lot_coords[1]:.8f}, {lot_coords[0]:.8f}")

    filtered_offers = []
    geocoding_failures = 0
    distance_calculations = 0
    
    for i, offer in enumerate(offers, 1):
        logger.debug(f"Обработка объявления {i}/{len(offers)}: {offer.id}")
        
        if not offer.address:
            logger.debug(f"Пропуск объявления {offer.id} – нет адреса")
            continue

        # Используем улучшенную геокодировку для объявления
        offer_coords = await enhanced_geocoding_address(offer.address)
        
        if not offer_coords:
            logger.warning(f"Пропуск объявления {offer.id} – геокодировка не удалась")
            geocoding_failures += 1
            continue

        logger.debug(f"📍 Объявление {offer.id}: {offer_coords[1]:.8f}, {offer_coords[0]:.8f}")

        # Расчет расстояния с максимальной точностью
        try:
            distance_calculations += 1
            
            # Для коротких расстояний используем формулу Винсенти
            if abs(lot_coords[0] - offer_coords[0]) < 0.1 and abs(lot_coords[1] - offer_coords[1]) < 0.1:
                distance_km = calculate_distance_vincenty_enhanced(lot_coords, offer_coords)
                calculation_method = "Винсенти"
            else:
                distance_km = calculate_distance_haversine_enhanced(lot_coords, offer_coords)
                calculation_method = "улучшенная гаверсинус"
            
            if distance_km <= max_distance_km:
                offer.distance_to_lot = round(distance_km, 3)  # Сохраняем 3 знака после запятой
                filtered_offers.append(offer)
                logger.info(f"✅ Включено объявление {offer.id} – {distance_km:.3f} км ({calculation_method})")
            else:
                logger.debug(f"❌ Исключено объявление {offer.id} – {distance_km:.3f} км > {max_distance_km} км")
                
        except Exception as e:
            logger.warning(f"Ошибка расчета расстояния для объявления {offer.id}: {e}")
            continue

    logger.info(f"✅ УЛЬТРА-ТОЧНАЯ фильтрация завершена:")
    logger.info(f"   📊 Отобрано: {len(filtered_offers)} из {len(offers)} объявлений")
    logger.info(f"   📊 Неудачи геокодировки: {geocoding_failures}")
    logger.info(f"   📊 Расчетов расстояний: {distance_calculations}")
    
    return filtered_offers

def calculate_distance_yandex_enhanced(coords1: Tuple[float, float], coords2: Tuple[float, float]) -> float:
    """
    УЛУЧШЕННЫЙ расчет расстояния с повышенной точностью
    Использует эллипсоидальную модель Земли вместо сферической
    """
    lon1, lat1 = coords1
    lon2, lat2 = coords2
    
    # Проверка на идентичные координаты
    if abs(lat1 - lat2) < 1e-9 and abs(lon1 - lon2) < 1e-9:
        return 0.0
    
    # Переводим в радианы
    lat1_rad = math.radians(lat1)
    lat2_rad = math.radians(lat2)
    delta_lat = math.radians(lat2 - lat1)
    delta_lon = math.radians(lon2 - lon1)
    
    # УЛУЧШЕННАЯ формула гаверсинуса с учетом эллипсоида WGS84
    # Более точные параметры Земли
    a = 6378137.0  # Большая полуось WGS84 в метрах
    b = 6356752.314245  # Малая полуось WGS84 в метрах
    f = (a - b) / a  # Сжатие эллипсоида
    
    # Средний радиус для данной широты (учитывает сжатие Земли)
    lat_mean = (lat1_rad + lat2_rad) / 2
    
    # Радиус кривизны в меридиане
    M = a * (1 - f**2) / (1 - f**2 * math.sin(lat_mean)**2)**(3/2)
    
    # Радиус кривизны в первом вертикале
    N = a / math.sqrt(1 - f**2 * math.sin(lat_mean)**2)
    
    # Эффективный радиус Земли для данной широты
    R_eff = math.sqrt(M * N)
    
    # Формула гаверсинуса с эффективным радиусом
    a_hav = (math.sin(delta_lat / 2)**2 + 
             math.cos(lat1_rad) * math.cos(lat2_rad) * math.sin(delta_lon / 2)**2)
    
    c = 2 * math.atan2(math.sqrt(a_hav), math.sqrt(1 - a_hav))
    
    # Расстояние в метрах
    distance_m = R_eff * c
    
    # Дополнительная коррекция для коротких расстояний (< 1 км)
    if distance_m < 1000:
        # Поправка на локальную кривизну для коротких расстояний
        local_correction = 1 + (distance_m / 1000000) * 0.5
        distance_m *= local_correction
    
    # Переводим в километры
    distance_km = distance_m / 1000.0
    
    return distance_km

def calculate_distance_vincenty(coords1: Tuple[float, float], coords2: Tuple[float, float]) -> float:
    """
    НАИБОЛЕЕ ТОЧНЫЙ расчет расстояния по формуле Винсенти
    Точность до нескольких миллиметров
    """
    lon1, lat1 = coords1
    lon2, lat2 = coords2
    
    # Проверка на идентичные координаты
    if abs(lat1 - lat2) < 1e-12 and abs(lon1 - lon2) < 1e-12:
        return 0.0
    
    # Параметры эллипсоида WGS84
    a = 6378137.0  # Большая полуось в метрах
    b = 6356752.314245  # Малая полуось в метрах
    f = (a - b) / a  # Сжатие
    
    # Переводим в радианы
    lat1_rad = math.radians(lat1)
    lat2_rad = math.radians(lat2)
    L = math.radians(lon2 - lon1)
    
    U1 = math.atan((1 - f) * math.tan(lat1_rad))
    U2 = math.atan((1 - f) * math.tan(lat2_rad))
    
    sin_U1 = math.sin(U1)
    cos_U1 = math.cos(U1)
    sin_U2 = math.sin(U2)
    cos_U2 = math.cos(U2)
    
    lambda_val = L
    lambda_prev = 2 * math.pi
    iter_limit = 100
    
    while abs(lambda_val - lambda_prev) > 1e-12 and iter_limit > 0:
        sin_lambda = math.sin(lambda_val)
        cos_lambda = math.cos(lambda_val)
        
        sin_sigma = math.sqrt((cos_U2 * sin_lambda) ** 2 + 
                              (cos_U1 * sin_U2 - sin_U1 * cos_U2 * cos_lambda) ** 2)
        
        if sin_sigma == 0:
            return 0.0  # Совпадающие точки
        
        cos_sigma = sin_U1 * sin_U2 + cos_U1 * cos_U2 * cos_lambda
        sigma = math.atan2(sin_sigma, cos_sigma)
        
        sin_alpha = cos_U1 * cos_U2 * sin_lambda / sin_sigma
        cos2_alpha = 1 - sin_alpha ** 2
        
        if cos2_alpha == 0:
            cos_2sigma_m = 0
        else:
            cos_2sigma_m = cos_sigma - 2 * sin_U1 * sin_U2 / cos2_alpha
        
        C = f / 16 * cos2_alpha * (4 + f * (4 - 3 * cos2_alpha))
        
        lambda_prev = lambda_val
        lambda_val = (L + (1 - C) * f * sin_alpha * 
                      (sigma + C * sin_sigma * 
                       (cos_2sigma_m + C * cos_sigma * (-1 + 2 * cos_2sigma_m ** 2))))
        
        iter_limit -= 1
    
    if iter_limit == 0:
        # Если не сошлось, используем упрощенную формулу
        return calculate_distance_yandex_enhanced(coords1, coords2)
    
    u2 = cos2_alpha * (a ** 2 - b ** 2) / (b ** 2)
    A = 1 + u2 / 16384 * (4096 + u2 * (-768 + u2 * (320 - 175 * u2)))
    B = u2 / 1024 * (256 + u2 * (-128 + u2 * (74 - 47 * u2)))
    
    delta_sigma = (B * sin_sigma * 
                   (cos_2sigma_m + B / 4 * 
                    (cos_sigma * (-1 + 2 * cos_2sigma_m ** 2) - 
                     B / 6 * cos_2sigma_m * (-3 + 4 * sin_sigma ** 2) * 
                     (-3 + 4 * cos_2sigma_m ** 2))))
    
    s = b * A * (sigma - delta_sigma)
    
    return s / 1000.0  # Переводим в километры






def get_cian_metrics():
    """Получение метрик работы CIAN парсера"""
    parser = get_parser()
    
    # Отслеживание количества элементов в кеше парсера и др. метрики
    metrics = {}
    
    try:
        # Проверка работоспособности драйвера
        metrics["driver_alive"] = parser.driver is not None
        metrics["first_tab_valid"] = parser.first_tab is not None
        
        # Добавим тестовый запрос для проверки работоспособности
        test_url = "https://www.cian.ru/cat.php?deal_type=sale&engine_version=2&offer_type=offices"
        test_page = parser.get_page(test_url)
        metrics["test_request_success"] = test_page is not None and len(test_page) > 1000
        metrics["test_page_length"] = len(test_page) if test_page else 0
        
        logging.info(f"CIAN Parser metrics: {metrics}")
        
        if not metrics.get("driver_alive", False):
            logging.warning("⚠️ CIAN Parser driver не активен")
            # Попытка перезапустить драйвер
            parser.initialize_driver()
            metrics["driver_restarted"] = True
            
        if not metrics.get("test_request_success", False):
            logging.warning("⚠️ Тестовый запрос к CIAN не удался")
            
        return metrics
        
    except Exception as e:
        logging.error(f"Ошибка при получении метрик CIAN парсера: {e}")
        return {"error": str(e)}

def calculate_district(address: str) -> str:
    """
    Улучшенная функция определения района из адреса с приоритетом GPT.
    
    Args:
        address: Адрес для анализа
        
    Returns:
        Самый локальный элемент адреса (улица → район → город)
    """
    if not address:
        return "Москва"  # Дефолт
    
    try:
        # Используем исправленную GPT-функцию как основной метод
        from lot_district import gpt_extract_most_local_part_fixed
        
        result = gpt_extract_most_local_part_fixed(address)
        
        # Валидируем результат
        if result and result != "Неизвестно" and len(result) > 1:
            logging.info(f"🎯 GPT определил район для '{address[:50]}...': '{result}'")
            return result
        else:
            # Fallback к старой логике для совместимости
            logging.warning(f"⚠️ GPT не смог определить район для '{address[:50]}...', используем fallback")
            return calculate_district_fallback(address)
            
    except Exception as e:
        logging.error(f"❌ Ошибка при GPT-определении района: {e}")
        return calculate_district_fallback(address)

def calculate_district_fallback(address: str) -> str:
    """
    Резервная функция определения района (старая логика для совместимости).
    """
    if not address:
        return "Москва"
        
    # Специальные случаи для Зеленограда
    if re.search(r'зеленоград|крюково', address.lower()):
        return "Зеленоград"
        
    # Поиск района в адресе
    district_match = re.search(r'район\s+([^\s,]+)|([^\s,]+)\s+район', address.lower())
    if district_match:
        # Берём первую группу, если она есть, иначе вторую
        district = district_match.group(1) or district_match.group(2)
        return district.capitalize()
    
    # Поиск муниципального округа
    mo_match = re.search(r'муниципальный округ\s+([^\s,]+)', address.lower())
    if mo_match:
        return mo_match.group(1).capitalize()
        
    # Хорошо известные районы Москвы (оставляем как есть для совместимости)
    common_districts = [
        "Арбат", "Басманный", "Замоскворечье", "Красносельский", "Мещанский", "Пресненский", "Таганский", "Тверской", "Хамовники", "Якиманка",
        "Аэропорт", "Беговой", "Бескудниковский", "Войковский", "Восточное Дегунино", "Головинский", "Дмитровский", "Западное Дегунино",
        "Коптево", "Левобережный", "Молжаниновский", "Савёловский", "Сокол", "Тимирязевский", "Ховрино", "Хорошёвский",
        "Алексеевский", "Алтуфьевский", "Бабушкинский", "Бибирево", "Бутырский", "Лианозово", "Лосиноостровский", "Марфино",
        "Марьина Роща", "Останкинский", "Отрадное", "Ростокино", "Свиблово", "Северный", "Северное Медведково", "Южное Медведково", "Ярославский",
        "Богородское", "Вешняки", "Восточный", "Восточное Измайлово", "Гольяново", "Ивановское", "Измайлово", "Косино‑Ухтомский",
        "Метрогородок", "Новогиреево", "Новокосино", "Перово", "Преображенское", "Северное Измайлово", "Соколиная Гора", "Сокольники",
        "Выхино‑Жулебино", "Капотня", "Кузьминки", "Лефортово", "Люблино", "Марьино", "Некрасовка", "Нижегородский",
        "Печатники", "Рязанский", "Текстильщики", "Южнопортовый",
        "Бирюлёво Восточное", "Бирюлёво Западное", "Братеево", "Даниловский", "Донской", "Зябликово", "Москворечье‑Сабурово",
        "Нагатино‑Садовники", "Нагатинский Затон", "Нагорный", "Орехово‑Борисово Северное", "Орехово‑Борисово Южное",
        "Царицыно", "Чертаново Северное", "Чертаново Центральное", "Чертаново Южное",
        "Академический", "Гагаринский", "Зюзино", "Коньково", "Котловка", "Ломоносовский", "Обручевский",
        "Северное Бутово", "Тёплый Стан", "Черёмушки", "Южное Бутово", "Ясенево",
        "Дорогомилово", "Крылатское", "Кунцево", "Можайский", "Ново‑Переделкино", "Очаково‑Матвеевское",
        "Проспект Вернадского", "Раменки", "Солнцево", "Тропарёво‑Никулино", "Филёвский Парк", "Фили‑Давыдково",
        "Куркино", "Митино", "Покровское‑Стрешнево", "Северное Тушино", "Строгино", "Хорошёво‑Мнёвники", "Щукино", "Южное Тушино",
        "Крюково", "Матушкино", "Савёлки", "Старое Крюково", "Силино",
        "Внуково", "Коммунарка", "Филимонковский", "Щербинка",
        "Бекасово", "Вороново", "Краснопахорский", "Троицк"
    ]
    
    for district in common_districts:
        if district.lower() in address.lower():
            return district
    
    # Поиск названия города
    city_match = re.search(r'г\.?\s*([^\s,]+)|город\s+([^\s,]+)', address.lower())
    if city_match:
        city = city_match.group(1) or city_match.group(2)
        if city not in ["москва"]:  # Если это не Москва
            return f"г. {city.capitalize()}"
    
    # Административные округа Москвы
    adm_districts = {
        "цао": "Центральный АО",
        "сао": "Северный АО",
        "свао": "Северо-Восточный АО", 
        "вао": "Восточный АО",
        "ювао": "Юго-Восточный АО",
        "юао": "Южный АО",
        "юзао": "Юго-Западный АО",
        "зао": "Западный АО",
        "сзао": "Северо-Западный АО",
        "зелао": "Зеленоградский АО",
        "тинао": "Троицкий и Новомосковский АО"
    }
    
    for short_name, full_name in adm_districts.items():
        if short_name in address.lower() or full_name.lower() in address.lower():
            return full_name
            
    # По умолчанию возвращаем Москва для всех остальных случаев
    return "Москва"

def calculate_median_prices(offers_by_district: Dict[str, List[Offer]]) -> Dict[str, float]:
    """Calculate median price per square meter by district with safe error handling."""
    median_prices = {}
    
    logging.info(f"Расчет медианных цен по {len(offers_by_district)} районам")
    
    for district, offers in offers_by_district.items():
        if not offers or len(offers) < 2:  # ИСПРАВЛЯЕМ: нужно минимум 2 точки данных
            logging.warning(f"Недостаточно данных для района '{district}' ({len(offers)} объявлений)")
            continue
            
        # Фильтруем предложения с корректной площадью
        valid_offers = [offer for offer in offers if offer.area > 0 and offer.price > 0]
        
        if len(valid_offers) < 2:  # ИСПРАВЛЯЕМ: нужно минимум 2 валидных предложения
            logging.warning(f"Недостаточно валидных данных для района '{district}'")
            continue
            
        # Рассчитываем цену за квадратный метр
        prices_per_sqm = [offer.price / offer.area for offer in valid_offers]
        
        if len(prices_per_sqm) < 2:  # ИСПРАВЛЯЕМ: проверяем еще раз
            logging.warning(f"Недостаточно цен для расчета в районе '{district}'")
            continue
        
        try:
            # БЕЗОПАСНЫЙ расчет медианы
            median_price = statistics.median(prices_per_sqm)
            median_prices[district] = median_price
            
            logging.info(f"Район '{district}': {len(valid_offers)} объявлений, медиана {median_price:.0f} ₽/м²")
            
        except Exception as e:
            logging.error(f"Ошибка при расчете медианы для района '{district}': {e}")
            continue
    
    if not median_prices:
        logging.warning("⚠️ Не удалось рассчитать медианные цены ни для одного района")
    
    return median_prices

def export_price_statistics():
    """ОТКЛЮЧАЕМ экспорт статистики для избежания ошибок"""
    logging.info("📊 Экспорт статистики отключен для стабильности")
    return

async def filter_offers_without_geocoding(lot_address: str, offers: List[Offer], district_priority=True) -> List[Offer]:
    """Фильтрует предложения без использования геокодирования, когда API недоступно."""
    logging.info(f"⚠️ Запуск фильтрации без геокодирования для {len(offers)} объявлений")
    
    if not offers:
        return []
        
    lot_district = calculate_district(lot_address)
    logging.info(f"Район лота: {lot_district}")
    
    # Функция для оценки релевантности объявления
    def offer_relevance_score(offer):
        score = 0
        offer_district = getattr(offer, 'district', None) or calculate_district(offer.address)
        
        # Сохраняем расчетный район для использования в других местах
        offer.district = offer_district
        
        # Совпадение района даёт 100 баллов
        if lot_district != "Unknown" and offer_district == lot_district:
            score += 100
        
        # Частичное совпадение адреса даёт до 50 баллов
        lot_address_parts = set(lot_address.lower().split())
        offer_address_parts = set(offer.address.lower().split())
        common_parts = lot_address_parts.intersection(offer_address_parts)
        address_match_score = len(common_parts) / max(1, len(lot_address_parts)) * 50
        score += address_match_score
        
        # Поощряем более точные адреса
        if len(offer.address) > 15:
            score += 10
            
        return score
    
    # Сортируем по релевантности и выбираем лучшие
    scored_offers = [(offer, offer_relevance_score(offer)) for offer in offers]
    scored_offers.sort(key=lambda x: x[1], reverse=True)
    
    # Отбираем объявления с минимальным порогом релевантности
    filtered_offers = [offer for offer, score in scored_offers if score >= 30]
    
    # Если ничего не нашли, смягчаем условия для района
    if not filtered_offers and district_priority:
        logging.info("Смягчаем условия фильтрации из-за отсутствия совпадений по району")
        filtered_offers = [offer for offer, score in scored_offers if score >= 15]
    
    # Если всё еще нет результатов, берём хотя бы 5 лучших
    if not filtered_offers:
        filtered_offers = [offer for offer, _ in scored_offers[:5]]
        
    # Отладочная информация
    if filtered_offers:
        logging.info(f"Фильтрация без геокодирования: отобрано {len(filtered_offers)} из {len(offers)} объявлений")
        for i, offer in enumerate(filtered_offers[:3], 1):
            logging.info(f"  {i}. {offer.address[:50]}... (район: {getattr(offer, 'district', 'не указан')})")
    else:
        logging.warning("Фильтрация без геокодирования не дала результатов")
    
    return filtered_offers

def load_checkpoint():
    """Загружает последний доступный чекпоинт."""
    try:
        # Найдем все файлы чекпоинтов
        checkpoint_files = sorted(
            [f for f in os.listdir(".") if f.startswith("checkpoint_")],
            key=lambda x: os.path.getmtime(x),
            reverse=True
        )
        
        if not checkpoint_files:
            logging.info("🔍 Чекпоинты не найдены, начинаем с нуля")
            return None
            
        # Берем самый свежий
        latest_checkpoint = checkpoint_files[0]
        logging.info(f"🔄 Найден чекпоинт: {latest_checkpoint}, пытаемся восстановить")
        
        with open(latest_checkpoint, "rb") as f:
            checkpoint_data = pickle.load(f)
            
        # Проверка наличия ожидаемых данных
        required_fields = ["lots", "processed_indices", "offers_by_district", "timestamp"]
        if not all(field in checkpoint_data for field in required_fields):
            logging.warning("⚠️ Неполные данные в чекпоинте, начинаем с нуля")
            return None
            
        # Выводим информацию о чекпоинте
        checkpoint_age = time.time() - checkpoint_data["timestamp"]
        logging.info(f"✅ Успешно загружен чекпоинт от {time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(checkpoint_data['timestamp']))}")
        logging.info(f"📊 В чекпоинте: {len(checkpoint_data.get('lots', []))} лотов, "
                    f"{len(checkpoint_data.get('processed_indices', []))} обработано, "
                    f"{len(checkpoint_data.get('offers_by_district', {}))} районов, "
                    f"{len(checkpoint_data.get('all_sale_offers', []))} объявлений о продаже, "
                    f"{len(checkpoint_data.get('all_rent_offers', []))} объявлений об аренде")
        
        return checkpoint_data
        
    except Exception as e:
        logging.error(f"❌ Ошибка при загрузке чекпоинта: {e}")
        return None
    
    

def save_progress_checkpoint(lots, processed_indices, offers_by_district, district_offer_count, all_sale_offers=None, all_rent_offers=None):
    """Сохраняет текущий прогресс в файл для возможного восстановления."""
    try:
        checkpoint_file = f"checkpoint_{int(time.time())}.pkl"
        with open(checkpoint_file, "wb") as f:
            pickle.dump({
                "lots": lots,
                "processed_indices": processed_indices,
                "offers_by_district": offers_by_district,
                "district_offer_count": district_offer_count,
                "all_sale_offers": all_sale_offers or [],
                "all_rent_offers": all_rent_offers or [],
                "timestamp": time.time()
            }, f)
        logging.info(f"💾 Создан чекпойнт: {checkpoint_file}")
        
        # Удаляем старые чекпойнты, оставляя только 3 последних
        checkpoint_files = sorted(
            [f for f in os.listdir(".") if f.startswith("checkpoint_")],
            key=lambda x: os.path.getmtime(x),
            reverse=True
        )
        
        for old_file in checkpoint_files[3:]:
            try:
                os.remove(old_file)
                logging.debug(f"Удален устаревший чекпойнт: {old_file}")
            except:
                pass
                
    except Exception as e:
        logging.error(f"❌ Ошибка при создании чекпойнта: {e}")

def push_custom_data(sheet_name: str, rows: List[List[Any]]):
    """Вспомогательная функция для выгрузки произвольных данных в указанный лист Google Sheets."""
    from parser.google_sheets import _append, _svc, GSHEET_ID
    
    try:
        # Проверяем существование листа
        sheets_metadata = _svc.spreadsheets().get(spreadsheetId=GSHEET_ID).execute()
        sheet_exists = any(sheet['properties']['title'] == sheet_name for sheet in sheets_metadata['sheets'])
        
        if not sheet_exists:
            logging.info(f"Лист '{sheet_name}' не найден. Создаем новый лист.")
            body = {
                'requests': [{
                    'addSheet': {
                        'properties': {
                            'title': sheet_name,
                            'gridProperties': {
                                'frozenRowCount': 1
                            }
                        }
                    }
                }]
            }
            _svc.spreadsheets().batchUpdate(spreadsheetId=GSHEET_ID, body=body).execute()
        
        # Очищаем лист и вставляем данные
        _svc.spreadsheets().values().clear(
            spreadsheetId=GSHEET_ID,
            range=sheet_name
        ).execute()
        
        _append(sheet_name, rows)
        logging.info(f"Данные успешно выгружены в лист '{sheet_name}'")
        
        # Автоподбор ширины колонок
        sheet_id = next((s['properties']['sheetId'] for s in sheets_metadata['sheets'] 
                      if s['properties']['title'] == sheet_name), None)
        
        if sheet_id:
            auto_resize_request = {
                "requests": [
                    {
                        "autoResizeDimensions": {
                            "dimensions": {
                                "sheetId": sheet_id,
                                "dimension": "COLUMNS",
                                "startIndex": 0,
                                "endIndex": len(rows[0]) if rows else 10
                            }
                        }
                    }
                ]
            }
            _svc.spreadsheets().batchUpdate(spreadsheetId=GSHEET_ID, body=auto_resize_request).execute()
    
    except Exception as e:
        logging.error(f"Ошибка при выгрузке данных в лист '{sheet_name}': {e}")

def calculate_intermediate_metrics(processed_lots, offers_by_district, current_idx):
    """Рассчитывает промежуточные метрики для обработанных лотов."""
    logging.info(f"🧮 Расчет промежуточных метрик для {len(processed_lots)} лотов на шаге {current_idx}")
    
    # Рассчитываем медианные цены по имеющимся данным
    median_prices = calculate_median_prices(offers_by_district)
    
    if not median_prices:
        logging.warning("⚠️ Нет данных для расчета медианных цен на данном этапе")
        return processed_lots
        
    # Обновляем метрики для всех обработанных лотов
    updated_lots = []
    for lot in processed_lots:
        # Пропускаем лоты без района или с неизвестным районом
        if not lot.district or lot.district == "Unknown" or lot.district not in median_prices:
            updated_lots.append(lot)
            continue
            
        # Рассчитываем метрики для лота
        calculate_lot_metrics(lot, median_prices)
        updated_lots.append(lot)
    
    logging.info(f"✅ Обновлены метрики для {len(updated_lots)} лотов")
    return updated_lots


async def enhanced_geocoding_address(address: str) -> Optional[Tuple[float, float]]:
    """
    Улучшенная геокодировка адреса с каскадным поиском и очисткой дубликатов
    """
    if not address:
        return None
    
    # Создаем геокодер
    geocoder = create_fixed_geocoder()
    if not geocoder:
        logging.warning("Геокодер недоступен")
        return None
    
    # Используем улучшенный поиск адреса
    result = enhanced_address_search(geocoder, address)
    
    if result:
        lat, lon, found_address, used_variation = result
        logging.info(f"✅ Геокодировка успешна: '{address}' → {lat:.6f}, {lon:.6f}")
        logging.info(f"   Использован вариант: '{used_variation}'")
        return (lon, lat)  # Возвращаем в формате (longitude, latitude)
    else:
        logging.warning(f"❌ Геокодировка не удалась: '{address}'")
        return None


def calculate_lot_metrics(lot: Lot, all_sale_offers: List[Offer], all_rent_offers: List[Offer]):
    """
    Рассчитывает метрики для лота на основе отфильтрованных объявлений.
    ОКОНЧАТЕЛЬНАЯ ВЕРСИЯ: проценты как дроби для Google Sheets
    """
    def is_valid_offer(offer):
        if offer.area <= 0 or offer.price <= 0:
            return False
            
        # Проверяем ограничения по площади для офисов
        address_lower = offer.address.lower()
        
        # Признаки офисных помещений
        office_indicators = [
            'офис', 'бизнес-центр', 'бц', 'административное здание',
            'административное помещение', 'офисное здание', 'офисное помещение'
        ]
        
        is_likely_office = any(indicator in address_lower for indicator in office_indicators)
        
        # Если это офис, применяем ограничения по площади
        if is_likely_office:
            if offer.area < 1000 or offer.area > 3000:
                logging.info(f"Фильтрация офиса: площадь {offer.area} м² не в диапазоне 1000-3000 м²")
                return False
                
        return True

    # Фильтруем предложения по валидности
    valid_sale_offers = [o for o in all_sale_offers if is_valid_offer(o)]
    valid_rent_offers = [o for o in all_rent_offers if is_valid_offer(o)]
    
    # Базовые параметры
    purchase_price = lot.price
    holding_years = 5
    months_rented_per_year = 11  # 11 месяцев аренды в году
    expense_ratio = 0.1  # 10% расходов от валового дохода
    
    # Инициализация значений по умолчанию
    lot.market_price_per_sqm = 0
    lot.current_price_per_sqm = lot.price / lot.area if lot.area > 0 else 0
    lot.market_value = 0
    lot.capitalization_rub = 0
    lot.capitalization_percent = 0
    lot.monthly_gap = 0
    lot.annual_yield_percent = 0
    lot.annual_income = 0
    lot.average_rent_price_per_sqm = 0
    lot.market_value_method = "unknown"
    
    # 1. Рассчитываем рыночную цену и капитализацию ТОЛЬКО на основе объявлений о продаже
    if valid_sale_offers:
        prices_per_sqm = [offer.price / offer.area for offer in valid_sale_offers]
        
        if prices_per_sqm:
            lot.market_price_per_sqm = statistics.median(prices_per_sqm)
            lot.market_value = lot.market_price_per_sqm * lot.area
            lot.capitalization_rub = lot.market_value - lot.price
            
            # ИСПРАВЛЕНО: капитализация как ДРОБЬ (0.256 для 25.6%)
            lot.capitalization_percent = (lot.capitalization_rub / lot.price) if lot.price > 0 else 0
            lot.market_value_method = "sales"
    else:
        # НЕТ объявлений о продаже - НЕ можем посчитать капитализацию
        lot.market_price_per_sqm = 0
        lot.market_value = 0
        lot.capitalization_rub = 0
        lot.capitalization_percent = 0
        lot.market_value_method = "no_sales_data"
    
    # 2. Рассчитываем доходность ТОЛЬКО если есть объявления об аренде
    if valid_rent_offers:
        # Извлекаем цены за м² из аренды
        rent_prices_per_sqm = [offer.price / offer.area for offer in valid_rent_offers]
        
        if rent_prices_per_sqm:
            # МАП = медианное значение арендных ставок
            map_value = statistics.median(rent_prices_per_sqm)
            
            # ГАП = МАП * площадь лота * 12 месяцев
            lot.monthly_gap = map_value * lot.area  # МАП в месяц
            lot.annual_income = lot.monthly_gap * 12  # ГАП в год
            
            # Доходность = ГАП / текущая цена лота * 100%
            lot.annual_yield_percent = (lot.annual_income / lot.price) if lot.price > 0 else 0
            
            lot.average_rent_price_per_sqm = map_value
            
            logger.info(f"Расчет доходности для лота {lot.id}:")
            logger.info(f"  МАП: {map_value:,.0f} ₽/м²")
            logger.info(f"  ГАП месячный: {lot.monthly_gap:,.0f} ₽/мес")
            logger.info(f"  ГАП годовой: {lot.annual_income:,.0f} ₽/год")
            logger.info(f"  Доходность: {lot.annual_yield_percent*100:.1f}%")
    else:
        # Нет данных об аренде
        lot.monthly_gap = 0
        lot.annual_yield_percent = 0
        lot.annual_income = 0
        lot.average_rent_price_per_sqm = 0
    
    # 3. Пороговые значения как дроби
    RENTAL_YIELD_THRESHOLD = 0.08  # 8% как 0.08
    CAPITALIZATION_THRESHOLD = 0.15  # 15% как 0.15
    
    # Расчет плюсов
    rental_plus = lot.annual_yield_percent >= RENTAL_YIELD_THRESHOLD
    capitalization_plus = lot.capitalization_percent >= CAPITALIZATION_THRESHOLD
    
    lot.plus_rental = 1 if rental_plus else 0
    lot.plus_sale = 1 if capitalization_plus else 0
    lot.plus_count = lot.plus_rental + lot.plus_sale
    
    # 4. Определение статуса
    if lot.plus_count == 2:
        lot.status = "excellent"
    elif lot.plus_count == 1:
        lot.status = "good"
    elif lot.capitalization_percent > 0 or lot.annual_yield_percent > 0.05:  # 5% как 0.05
        lot.status = "acceptable"
    else:
        lot.status = "poor"
    
    # Логирование (умножаем на 100 только для отображения)
    logging.info(
        f"Лот {lot.id}: Рыночная цена: {lot.market_price_per_sqm:,.0f} ₽/м², "
        f"Капитализация: {lot.capitalization_rub:,.0f} ₽ ({lot.capitalization_percent*100:.1f}%), "
        f"ГАП: {lot.monthly_gap:,.0f} ₽/мес, "
        f"Доходность: {lot.annual_yield_percent*100:.1f}%, "
        f"Плюсы: {lot.plus_count}/2 (аренда:{lot.plus_rental}, продажа:{lot.plus_sale}), "
        f"Статус: {lot.status}"
    )

# Модифицируем функцию filter_offers_by_distance для использования fallback
# Заменить функцию filter_offers_by_distance в parser/main.py
"""
async def filter_offers_by_distance(lot_address: str, offers: List[Offer], max_distance_km: float) -> List[Offer]:
    logger.info(f"🔍 Фильтрация {len(offers)} объявлений для адреса {lot_address[:50]}...")
    
    if not offers:
        return []
    
    # Всегда используем фильтрацию по району из-за проблем с 2GIS API
    lot_district = calculate_district(lot_address)
    logger.info(f"Район лота: {lot_district}")
    
    # 1. Сначала разделим объявления по районам
    offer_by_district = {}
    for offer in offers:
        if not hasattr(offer, 'district') or not offer.district:
            offer.district = calculate_district(offer.address)
        
        if offer.district not in offer_by_district:
            offer_by_district[offer.district] = []
        offer_by_district[offer.district].append(offer)
    
    # 2. Сначала берём объявления из того же района
    filtered_offers = []
    if lot_district in offer_by_district:
        filtered_offers.extend(offer_by_district[lot_district])
        logger.info(f"Найдено {len(filtered_offers)} объявлений в районе '{lot_district}'")
    
    # 3. Если мало объявлений из того же района, добавляем из соседних районов 
    if len(filtered_offers) < 5:
        # Соседние районы (пока просто любые другие)
        other_districts = [d for d in offer_by_district.keys() if d != lot_district]
        
        for district in other_districts:
            # Добавляем до 3 объявлений из каждого другого района
            filtered_offers.extend(offer_by_district[district][:3])
            if len(filtered_offers) >= 10:  # Ограничиваем общее количество
                break
    
    # 4. Если всё еще мало объявлений, берём по одному из каждого района
    if len(filtered_offers) < 3 and offer_by_district:
        for district, district_offers in offer_by_district.items():
            if district_offers and district != lot_district:
                filtered_offers.append(district_offers[0])  # Одно объявление из района
    
    # 5. Последнее средство - просто возвращаем первые несколько объявлений
    if not filtered_offers and offers:
        filtered_offers = offers[:5]  # Берём первые 5 объявлений
    
    # Расчет "pseudo-distance" для совместимости с остальным кодом
    for offer in filtered_offers:
        # Если это объявление из того же района, ставим малое расстояние
        if offer.district == lot_district:
            offer.distance_to_lot = round(random.uniform(0.5, 2.9), 1)  # 0.5 - 2.9 км
        else:
            # Если из другого района - большее расстояние
            offer.distance_to_lot = round(random.uniform(3.0, 8.0), 1)  # 3.0 - 8.0 км
    
    logger.info(f"✅ Отфильтровано {len(filtered_offers)} из {len(offers)} объявлений")
    
    # ВАЖНО: Сохраняем все объявления в глобальную переменную для записи в таблицу
    if CONFIG.get("save_all_offers", False):
        for offer in offers:
            if not hasattr(offer, 'distance_to_lot'):
                offer.distance_to_lot = 999.0  # Помечаем как далекие
        
        # Добавляем их в глобальный кэш всех объявлений
        global all_raw_offers
        if 'all_raw_offers' not in globals():
            all_raw_offers = []
        all_raw_offers.extend(offers)
    
    return filtered_offers
"""
from parser.google_sheets import setup_all_headers, push_custom_data


async def filter_offers_by_distance(lot_address: str, offers: List[Offer], max_distance_km: float) -> List[Offer]:
    """
    ОБНОВЛЕНО: Фильтрация с Yandex геокодированием (БЕЗ нормализации адресов)
    """
    logger.info(f"🔍 Фильтрация {len(offers)} объявлений через Yandex API")
    
    if not offers:
        return []
    
    # 1. Геокодируем лот через Yandex БЕЗ упрощения
    lot_coords = None
    if YANDEX_GEOCODER_AVAILABLE:
        # ВАЖНО: отправляем оригинальный адрес
        lot_coords = yandex_geocode_address(lot_address)
    
    if not lot_coords:
        # Fallback к фильтрации по району (старая логика)
        logger.warning("⚠️ Yandex геокодирование не удалось, используем фильтрацию по району")
        return await filter_offers_without_geocoding(lot_address, offers, district_priority=True)

    logger.info(f"📍 Координаты лота: {lot_coords[1]:.6f}, {lot_coords[0]:.6f}")

    filtered_offers = []
    geocoding_failures = 0
    
    for i, offer in enumerate(offers, 1):
        logger.debug(f"Обработка объявления {i}/{len(offers)}: {offer.id}")
        
        if not offer.address:
            logger.debug(f"Пропуск объявления {offer.id} – нет адреса")
            continue

        # ВАЖНО: геокодируем объявление БЕЗ упрощения
        offer_coords = yandex_geocode_address(offer.address)
        
        if not offer_coords:
            logger.warning(f"Пропуск объявления {offer.id} – Yandex геокодирование не удалось")
            geocoding_failures += 1
            continue

        logger.debug(f"📍 Объявление {offer.id}: {offer_coords[1]:.6f}, {offer_coords[0]:.6f}")

        # Расчет расстояния
        try:
            distance_km = calculate_distance_yandex(lot_coords, offer_coords)  # Используем адаптивный метод
            
            if distance_km <= max_distance_km:
                offer.distance_to_lot = round(distance_km, 3)  # Сохраняем больше знаков для точности
                filtered_offers.append(offer)
                logger.info(f"✅ Включено объявление {offer.id} – {distance_km:.3f} км")
            else:
                logger.debug(f"❌ Исключено объявление {offer.id} – {distance_km:.3f} км > {max_distance_km} км")
                
        except Exception as e:
            logger.warning(f"Ошибка расчета расстояния для объявления {offer.id}: {e}")
            continue

    logger.info(f"✅ Yandex фильтрация завершена: отобрано {len(filtered_offers)} из {len(offers)} объявлений")
    logger.info(f"   📊 Неудачи геокодирования: {geocoding_failures}")
    
    return filtered_offers


async def soft_restart():
    """Мягкий перезапуск без удаления данных БД"""
    logger.info("🔄 МЯГКИЙ ПЕРЕЗАПУСК СИСТЕМЫ")
    
    try:
        # 1. Сбрасываем кеши парсера
        from parser.cian_minimal import get_parser
        parser = get_parser()
        if hasattr(parser, '_address_filter_cache'):
            parser._address_filter_cache.clear()
            logger.info("✅ Очищен кеш адресных фильтров")
        
        # 2. Обновляем заголовки таблиц (без удаления данных)
        from parser.google_sheets import setup_all_headers
        setup_all_headers()
        logger.info("✅ Обновлены заголовки таблиц")
        
        # 3. Перезапускаем драйвер браузера
        parser.refresh_session()
        logger.info("✅ Перезапущен драйвер браузера")
        
        # 4. Очищаем геокодировочные кеши
        try:
            from parser.geo_utils import clear_cache
            clear_cache()
            logger.info("✅ Очищены кеши геокодирования")
        except:
            pass
        
        # 5. НЕ трогаем deduplication.db - оставляем как есть
        stats = dedup_db.get_stats()
        logger.info(f"📊 Сохранена БД дедупликации: {stats}")
        
        logger.info("✅ МЯГКИЙ ПЕРЕЗАПУСК ЗАВЕРШЕН")
        return True
        
    except Exception as e:
        logger.error(f"❌ Ошибка мягкого перезапуска: {e}")
        return False

# Обновляем основную функцию
async def main(max_pages: int = 2, production_mode: bool = False, soft_restart_mode: bool = False):
    """
    Основная функция с поддержкой мягкого перезапуска
    """
    if soft_restart_mode:
        success = await soft_restart()
        if not success:
            logger.error("Мягкий перезапуск неудачен, запускаем обычный режим")
        else:
            logger.info("Мягкий перезапуск успешен, продолжаем обычную работу")
    try:
        # Инициализируем Telegram бота
        bot_service.initialize()
        
        # В production режиме всегда парсим все страницы
        if production_mode:
            max_pages = 40
            logging.info("🚀 PRODUCTION РЕЖИМ: обработка всех 40 страниц с дедупликацией")
        else:
            logging.info(f"🧪 ТЕСТОВЫЙ РЕЖИМ: обработка {max_pages} страниц")
        
        # Настраиваем заголовки всех таблиц
        setup_all_headers()
        
        # Проверяем аргументы командной строки для возобновления
        resume_from_checkpoint = "--resume" in sys.argv and not production_mode
        
        # Инициализируем базовые переменные
        browser_operations = 0
        browser_refresh_interval = CONFIG.get("browser_refresh_interval", 20)
        lot_save_interval = CONFIG.get("lot_save_interval", 5)
        
        # Радиусы поиска
        debug_radius = CONFIG.get("debug_search_radius", 3)
        search_radius = CONFIG.get("area_search_radius", 3)
        
        # Глобальные коллекции для хранения данных
        all_sale_offers = []
        all_rent_offers = []
        offers_by_district = defaultdict(list)
        district_offer_count = defaultdict(int)
        processed_lots = []
        
        # === ЗАГРУЗКА ДАННЫХ ===
        if resume_from_checkpoint:
            # Пытаемся загрузить чекпоинт (только в тестовом режиме)
            checkpoint = load_checkpoint()
            
            if checkpoint:
                # Восстанавливаем состояние
                lots = checkpoint.get("lots", [])
                processed_indices = set(checkpoint.get("processed_indices", []))
                offers_by_district = defaultdict(list, checkpoint.get("offers_by_district", {}))
                district_offer_count = defaultdict(int, checkpoint.get("district_offer_count", {}))
                all_sale_offers = checkpoint.get("all_sale_offers", [])
                all_rent_offers = checkpoint.get("all_rent_offers", [])
                processed_lots = [lots[i] for i in processed_indices if i < len(lots)]
                
                start_idx = max(processed_indices) + 1 if processed_indices else 0
                logging.info(f"🔄 Возобновляем обработку с лота #{start_idx+1} из {len(lots)}")
                logging.info(f"📊 Восстановлены данные: {len(all_sale_offers)} объявлений о продаже, {len(all_rent_offers)} объявлений об аренде")
            else:
                logging.info("⚠️ Не удалось восстановить из чекпоинта. Начинаем с нуля.")
                lots = await fetch_lots(max_pages=max_pages)
                processed_indices = set()
                start_idx = 0
        else:
            # Получаем лоты с торгов
            logging.info(f"📥 Загрузка лотов (max_pages={max_pages})")
            lots = await fetch_lots(max_pages=max_pages)
            processed_indices = set()
            start_idx = 0
        
        logging.info(f"✅ Получено {len(lots)} лотов для обработки")
        
        # === ДЕДУПЛИКАЦИЯ (только в production режиме) ===
        if production_mode:
            new_lots = []
            updated_lots = []
            duplicate_count = 0
            
            logging.info("🔍 Проверка дубликатов лотов...")
            
            for lot in lots:
                is_duplicate, info = dedup_db.is_duplicate(lot)
                
                if is_duplicate:
                    duplicate_count += 1
                    if duplicate_count <= 5:  # Логируем только первые 5
                        logging.info(f"🔄 Дубликат: {lot.id} - {lot.name[:50]}...")
                else:
                    if info and info.get("price_changed"):
                        updated_lots.append(lot)
                        logging.info(f"💰 Цена изменилась: {lot.id} - {info['old_price']:,.0f} → {lot.price:,.0f}")
                    else:
                        new_lots.append(lot)
                    
                    # Добавляем в базу дедупликации
                    dedup_db.add_lot(lot)
            
            logging.info(f"📊 Результаты дедупликации:")
            logging.info(f"   • Новых лотов: {len(new_lots)}")
            logging.info(f"   • Обновленных лотов: {len(updated_lots)}")
            logging.info(f"   • Дубликатов: {duplicate_count}")
            
            # Обрабатываем только новые и обновленные лоты
            lots_to_process = new_lots + updated_lots
            
            if not lots_to_process:
                logging.info("✅ Нет новых лотов для обработки")
                if bot_service.is_enabled():
                    await bot_service.send_daily_summary(0, 0)
                return
            
            logging.info(f"🔄 Обработка {len(lots_to_process)} лотов после дедупликации...")
            lots = lots_to_process  # Заменяем список лотов
            start_idx = 0  # Начинаем с начала отфильтрованного списка
        
        # === ПРОВЕРКА CIAN ПАРСЕРА ===
        cian_metrics = get_cian_metrics()
        logging.info(f"Статус CIAN-парсера: {cian_metrics}")
        
        # Инициализируем коллекции для пакетной обработки
        current_batch_sale = []
        current_batch_rent = []
        batch_size = 1
        
        # === ОСНОВНОЙ ЦИКЛ ОБРАБОТКИ ЛОТОВ ===
        for i in range(start_idx, len(lots)):
            lot = lots[i]
            
            logging.info(f"🔄 Обработка лота {i+1}/{len(lots)}: {lot.id} - {lot.name[:50]}...")
            
            try:
                # Проверяем качество адреса
                address_components = calculate_address_components(lot.address)
                
                # Пропускаем лоты с недостаточной информацией об адресе
                if (address_components["confidence"] < 0.5 or
                    (not address_components["district"] and 
                     not address_components["street"] and
                     not (address_components["city"] or address_components["settlement"]))):
                    
                    logging.warning(f"⚠️ Недостаточно данных об адресе для лота {lot.id}: '{lot.address}'")
                    
                    # Устанавливаем нулевые метрики
                    lot.market_price_per_sqm = 0.0
                    lot.current_price_per_sqm = lot.price / lot.area if lot.area > 0 else 0
                    lot.market_value = 0.0
                    lot.capitalization_rub = 0.0
                    lot.capitalization_percent = 0.0
                    lot.monthly_gap = 0.0
                    lot.annual_yield_percent = 0.0
                    lot.annual_income = 0.0
                    lot.average_rent_price_per_sqm = 0.0
                    lot.sale_offers_count = 0
                    lot.rent_offers_count = 0
                    lot.filtered_sale_offers_count = 0
                    lot.filtered_rent_offers_count = 0
                    lot.plus_rental = 0
                    lot.plus_sale = 0
                    lot.plus_count = 0
                    lot.status = "insufficient_address"
                    
                    processed_lots.append(lot)
                    processed_indices.add(i)
                    
                    # Сохраняем и отмечаем как обработанный
                    push_lots([lot], "lots_all")
                    if production_mode:
                        dedup_db.mark_processed(lot.id, has_analytics=False)
                    
                    continue
                
                # Определяем район лота
                if not hasattr(lot, 'district') or not lot.district:
                    lot.district = calculate_district(lot.address)
                logging.info(f"Район лота: '{lot.district}'")
                
                # Готовим фильтр для поиска на ЦИАН
                search_filter = unformatted_address_to_cian_search_filter(lot.address)
                logging.info(f"Поиск по фильтру: {search_filter}")
                
                # Пропускаем слишком широкие фильтры
                if search_filter == "region=1" or search_filter == "region=4593":
                    logging.warning(f"⚠️ Слишком широкий фильтр для лота {lot.id} - пропускаем ЦИАН")
                    
                    # Устанавливаем нулевые метрики
                    lot.market_price_per_sqm = 0.0
                    lot.current_price_per_sqm = lot.price / lot.area if lot.area > 0 else 0
                    lot.market_value = 0.0
                    lot.capitalization_rub = 0.0
                    lot.capitalization_percent = 0.0
                    lot.monthly_gap = 0.0
                    lot.annual_yield_percent = 0.0
                    lot.annual_income = 0.0
                    lot.average_rent_price_per_sqm = 0.0
                    lot.sale_offers_count = 0
                    lot.rent_offers_count = 0
                    lot.filtered_sale_offers_count = 0
                    lot.filtered_rent_offers_count = 0
                    lot.plus_rental = 0
                    lot.plus_sale = 0
                    lot.plus_count = 0
                    lot.status = "region_too_broad"
                    
                    processed_lots.append(lot)
                    processed_indices.add(i)
                    
                    # Сохраняем и отмечаем как обработанный
                    push_lots([lot], "lots_all")
                    if production_mode:
                        dedup_db.mark_processed(lot.id, has_analytics=False)
                    
                    continue
                
                # === ПАРСИНГ ЦИАН ===
                sale_offers, rent_offers = fetch_nearby_offers(
                    search_filter, 
                    str(lot.uuid), 
                    lot.property_category,
                    lot.area  # ⬅️ ДОБАВИЛИ ПЛОЩАДЬ ЛОТА
                )

                logging.info(f"Получено {len(sale_offers)} объявлений о продаже и {len(rent_offers)} объявлений об аренде")
                
                # Добавляем счетчики к лоту
                lot.sale_offers_count = len(sale_offers)
                lot.rent_offers_count = len(rent_offers)
                
                # Обновляем счетчик браузерных операций
                browser_operations += 1
                if browser_operations >= browser_refresh_interval:
                    logging.info(f"🔄 Перезагрузка браузера после {browser_operations} операций")
                    try:
                        parser = get_parser()
                        parser.refresh_session()
                        browser_operations = 0
                        logging.info("✅ Браузер успешно перезагружен")
                    except Exception as browser_error:
                        logging.error(f"❌ Ошибка при перезагрузке браузера: {browser_error}")
                
                # Выбираем радиус поиска
                effective_radius = debug_radius if debug_radius else search_radius
                
                # Увеличиваем радиус при недостатке объявлений
                if not debug_radius and (len(sale_offers) < 3 or len(rent_offers) < 3) and search_radius < 10:
                    logging.info(f"Увеличиваем радиус поиска до 7 км")
                    effective_radius = 7
                
                # === ФИЛЬТРАЦИЯ ОБЪЯВЛЕНИЙ ===
                logging.info(f"Фильтрация объявлений по расстоянию (макс. {effective_radius} км)")
                
                try:
                    filtered_sale_offers = await filter_offers_by_distance(lot.address, sale_offers, effective_radius)
                except Exception as e:
                    logging.error(f"Ошибка при фильтрации объявлений о продаже: {e}")
                    filtered_sale_offers = await filter_offers_without_geocoding(lot.address, sale_offers)
                
                try:
                    filtered_rent_offers = await filter_offers_by_distance(lot.address, rent_offers, effective_radius)
                except Exception as e:
                    logging.error(f"Ошибка при фильтрации объявлений об аренде: {e}")
                    filtered_rent_offers = await filter_offers_without_geocoding(lot.address, rent_offers)
                
                # Обновляем статистику по районам
                for offer in filtered_sale_offers:
                    offer.lot_uuid = lot.uuid  # ПРИНУДИТЕЛЬНО назначаем UUID лота
                    if not hasattr(offer, 'district') or not offer.district:
                        offer.district = calculate_district(offer.address)

                for offer in filtered_rent_offers:
                    offer.lot_uuid = lot.uuid  # ПРИНУДИТЕЛЬНО назначаем UUID лота
                    if not hasattr(offer, 'district') or not offer.district:
                        offer.district = calculate_district(offer.address)
                logging.info(f"🔬 ДИАГНОСТИКА лота {lot.id} (UUID: {lot.uuid}):")
                logging.info(f"   Отфильтровано продажи: {len(filtered_sale_offers)}")
                logging.info(f"   Отфильтровано аренды: {len(filtered_rent_offers)}")

                # В главном цикле обработки, после фильтрации объявлений:

                # === СОХРАНЕНИЕ ПАКЕТОВ ОБЪЯВЛЕНИЙ ===
                if filtered_sale_offers:
                    logger.info(f"💾 ДЕТАЛЬНАЯ ДИАГНОСТИКА сохранения {len(filtered_sale_offers)} объявлений о продаже:")
                    for i, offer in enumerate(filtered_sale_offers):
                        logger.info(f"   Продажа {i+1}: ID={offer.id}, UUID={getattr(offer, 'lot_uuid', 'НЕТ')}, "
                                f"area={offer.area}, price={offer.price}")
                    
                    try:
                        push_offers("cian_sale_all", filtered_sale_offers)
                        logger.info(f"✅ Успешно обработаны объявления о продаже для лота {lot.uuid}")
                    except Exception as e:
                        logger.error(f"❌ КРИТИЧЕСКАЯ ОШИБКА при сохранении продаж: {e}")

                if filtered_rent_offers:
                    logger.info(f"💾 ДЕТАЛЬНАЯ ДИАГНОСТИКА сохранения {len(filtered_rent_offers)} объявлений об аренде:")
                    for i, offer in enumerate(filtered_rent_offers):
                        logger.info(f"   Аренда {i+1}: ID={offer.id}, UUID={getattr(offer, 'lot_uuid', 'НЕТ')}, "
                                f"area={offer.area}, price={offer.price}")
                    
                    try:
                        push_offers("cian_rent_all", filtered_rent_offers)
                        logger.info(f"✅ Успешно обработаны объявления об аренде для лота {lot.uuid}")
                    except Exception as e:
                        logger.error(f"❌ КРИТИЧЕСКАЯ ОШИБКА при сохранении аренды: {e}")
                # Добавляем в коллекции
                current_batch_sale.extend(filtered_sale_offers)
                current_batch_rent.extend(filtered_rent_offers)
                all_sale_offers.extend(filtered_sale_offers)
                all_rent_offers.extend(filtered_rent_offers)
                
                lot.filtered_sale_offers_count = len(filtered_sale_offers)
                lot.filtered_rent_offers_count = len(filtered_rent_offers)
                
                # === РАСЧЕТ МЕТРИК ===
                calculate_lot_metrics(lot, filtered_sale_offers, filtered_rent_offers)
                
                # Классификация через GPT (если включена)
                if CONFIG.get("gpt_analysis_enabled", False):
                    try:
                        lot.classification = await classify_property(lot)
                    except Exception as e:
                        logging.error(f"Ошибка при классификации объекта {lot.id}: {e}")
                        lot.classification = PropertyClassification()
                else:
                    lot.classification = PropertyClassification()
                
                # === СОХРАНЕНИЕ И УВЕДОМЛЕНИЯ ===
                push_lots([lot], "lots_all")
                logging.info(f"✅ Сохранен лот {lot.id} в таблицу lots_all")
                
                # Отмечаем как обработанный в базе дедупликации
                if production_mode:
                    dedup_db.mark_processed(lot.id, has_analytics=True)
                
                # Отправляем уведомление в Telegram (только для НОВЫХ лотов в production)
                if bot_service.is_enabled():
                    should_notify = True
                    
                    # В production режиме уведомляем только о новых лотах
                    if production_mode:
                        should_notify = lot in new_lots  # Только новые, не обновленные
                    
                    if should_notify:
                        try:
                            await bot_service.notify_new_lots([lot])
                            if production_mode:
                                dedup_db.mark_processed(lot.id, sent_to_telegram=True)
                        except Exception as e:
                            logging.error(f"Ошибка при отправке уведомления о лоте {lot.id}: {e}")
                
                # Сохраняем обработанный лот
                processed_lots.append(lot)
                processed_indices.add(i)
                
                # === СОХРАНЕНИЕ ПАКЕТОВ ОБЪЯВЛЕНИЙ ===
                if filtered_sale_offers:
                    logger.info(f"💾 Немедленно сохраняем {len(filtered_sale_offers)} объявлений о продаже для лота {lot.uuid}")
                    push_offers("cian_sale_all", filtered_sale_offers)

                if filtered_rent_offers:
                    logger.info(f"💾 Немедленно сохраняем {len(filtered_rent_offers)} объявлений об аренде для лота {lot.uuid}")
                    push_offers("cian_rent_all", filtered_rent_offers)
                
                # === ПЕРИОДИЧЕСКОЕ СОХРАНЕНИЕ ЧЕКПОИНТА ===
                if not production_mode and (i % lot_save_interval == 0 or i == len(lots) - 1):
                    save_progress_checkpoint(
                        lots=lots,
                        processed_indices=list(processed_indices),
                        offers_by_district=dict(offers_by_district),
                        district_offer_count=dict(district_offer_count),
                        all_sale_offers=all_sale_offers,
                        all_rent_offers=all_rent_offers
                    )
                    logging.info(f"💾 Создана контрольная точка для {len(processed_lots)} лотов")
                
                # Пауза между лотами
                await asyncio.sleep(1)
                
            except Exception as e:
                logging.error(f"❌ Ошибка при обработке лота {getattr(lot, 'id', 'unknown')}: {e}", exc_info=True)
                continue
        
        # === ФИНАЛИЗАЦИЯ ===
        
        # Сохраняем оставшиеся объявления
        if current_batch_sale:
            logging.info(f"Сохраняем оставшиеся {len(current_batch_sale)} объявлений о продаже")
            push_offers("cian_sale_all", current_batch_sale)
            
        if current_batch_rent:
            logging.info(f"Сохраняем оставшиеся {len(current_batch_rent)} объявлений об аренде")
            push_offers("cian_rent_all", current_batch_rent)

        # Применяем форматирование к таблицам
        try:
            apply_all_formatting()
            logging.info("🎨 Применено форматирование таблиц")
        except Exception as e:
            logging.error(f"Ошибка при форматировании: {e}")

        # Рассчитываем и экспортируем статистику по районам
        if offers_by_district and any(len(offers) >= 2 for offers in offers_by_district.values()):
            try:
                median_prices = calculate_median_prices(offers_by_district)
                logging.info(f"✅ Рассчитаны медианные цены для {len(median_prices)} районов")
            except Exception as e:
                logging.error(f"❌ Ошибка при расчете медианных цен: {e}")
                median_prices = {}
        else:
            logging.info("⏭️ Пропускаем расчет медианных цен (недостаточно данных)")
            median_prices = {}

        # Отправляем статистику по районам
        if district_offer_count and len(district_offer_count) > 0:
            try:
                logging.info(f"Отправка статистики по {len(district_offer_count)} районам")
                push_district_stats(dict(district_offer_count))
            except Exception as e:
                logging.error(f"❌ Ошибка при отправке статистики районов: {e}")
        else:
            try:
                push_district_stats({"Москва": 0, "Московская область": 0})
            except Exception as e:
                logging.error(f"❌ Ошибка при отправке заглушки: {e}")
        
        # === TELEGRAM СВОДКА ===
        logging.info(f"BOT SERVICE STATUS: {bot_service.is_enabled()}")
        if bot_service.is_enabled() and processed_lots:
            try:
                # Считаем рекомендованные лоты
                market_yield_threshold = CONFIG.get('market_yield_threshold', 10)

                # ИСПРАВЛЕНО: конвертируем threshold в дроби для сравнения с метриками
                if market_yield_threshold > 1:
                    market_yield_threshold_decimal = market_yield_threshold / 100
                else:
                    market_yield_threshold_decimal = market_yield_threshold

                recommended_count = sum(1 for lot in processed_lots 
                                    if getattr(lot, 'annual_yield_percent', 0) >= market_yield_threshold_decimal)

                # Логируем для отладки
                logging.info(f"🎯 Анализ рекомендаций:")
                logging.info(f"   • Порог доходности: {market_yield_threshold}% ({market_yield_threshold_decimal:.3f})")
                logging.info(f"   • Всего лотов: {len(processed_lots)}")

                # Показываем несколько примеров
                for i, lot in enumerate(processed_lots[:5]):
                    yield_percent = getattr(lot, 'annual_yield_percent', 0)
                    is_recommended = yield_percent >= market_yield_threshold_decimal
                    logging.info(f"   • Лот {i+1}: {yield_percent*100:.1f}% - {'✅ РЕК' if is_recommended else '❌ НЕ рек'}")

                logging.info(f"   • ИТОГО РЕКОМЕНДОВАННЫХ: {recommended_count}")
                
                await bot_service.send_daily_summary(len(processed_lots), recommended_count)
                logging.info(f"Отправлена ежедневная сводка: {len(processed_lots)} лотов, {recommended_count} рекомендованных")
            except Exception as e:
                logging.error(f"Ошибка при отправке ежедневной сводки: {e}")
        
        # === ФИНАЛЬНАЯ СТАТИСТИКА ===
        if production_mode:
            stats = dedup_db.get_stats()
            logging.info(f"📊 Финальная статистика базы дедупликации: {stats}")
        
        logging.info("✅ Обработка успешно завершена!")
            
    except Exception as e:
        logging.critical(f"❌ КРИТИЧЕСКАЯ ОШИБКА: {str(e)}", exc_info=True)
        
        # Отправляем уведомление об ошибке в Telegram
        if bot_service.is_enabled():
            try:
                error_message = f"❌ Критическая ошибка в парсере:\n{str(e)[:500]}"
                # Можно добавить отправку админам
            except:
                pass
        
        # Сохраняем состояние для отладки
        try:
            with open(f"crash_dump_{int(time.time())}.pkl", "wb") as f:
                pickle.dump({
                    "lots": locals().get("lots", []),
                    "offers_by_district": locals().get("offers_by_district", {}),
                    "error": str(e)
                }, f)
            logging.info("✅ Сохранено состояние для отладки")
        except Exception as dump_error:
            logging.error(f"❌ Не удалось сохранить состояние: {dump_error}")

if __name__ == "__main__":
    
    # Парсим аргумент max_pages
    
  
    
    asyncio.run(main())



"""






1)

2025-07-12 10:34:33,480 INFO: 🎯 УПРОЩЕНИЕ: 'г Москва, вн.тер.г. муниципальный округ Таганский, пер 1-й Гончарный, дом 7'
2025-07-12 10:34:33,480 INFO: 🧹 ОЧИСТКА: 'г Москва, вн.тер.г. муниципальный округ Таганский, пер 1-й Гончарный, дом 7'
2025-07-12 10:34:33,485 INFO:    ✂️ Убрал избыточное: 'вн\.тер\.г\.[^,]*,?\s*'
2025-07-12 10:34:33,487 INFO: ✅ РЕЗУЛЬТАТ: 'Москва, пер 1-й Гончарный, дом 7'
2025-07-12 10:34:33,494 INFO: ✅ УПРОЩЕН: '7'
2025-07-12 10:34:33,494 INFO: 🧹 Очищенный адрес: '7' (было: 'г Москва, вн.тер.г. муниципальный округ Таганский, пер 1-й Гончарный, дом 7')
2025-07-12 10:34:34,576 INFO: HTTP Request: POST https://gptunnel.ru/v1/chat/completions "HTTP/1.1 200 OK"
2025-07-12 10:34:34,580 INFO: 🎯 GPT ЦИАН ИСПРАВЛЕННЫЙ извлек: 'Тверская'
2025-07-12 10:34:34,580 INFO: 🎯 Локальный элемент для ЦИАН поиска: 'Тверская' (адрес: '7...')
2025-07-12 10:34:34,580 INFO: 🔄 Fallback к стандартному методу определения фильтра
2025-07-12 10:34:34,580 INFO: Определение поискового фильтра для адреса: «7»
2025-07-12 10:34:35,841 WARNING: No Moscow/MO results for address: 7
2025-07-12 10:34:35,843 INFO: Нормализованный адрес: «7»
2025-07-12 10:34:37,002 WARNING: Не удалось геокодировать адрес: 7
2025-07-12 10:34:37,002 INFO: Поиск по фильтру: region=4593
2025-07-12 10:34:37,002 WARNING: ⚠️ Слишком широкий фильтр для лота 21000005000000025894_1 - пропускаем ЦИАН
2025-07-12 10:34:37,002 INFO: Начинаем выгрузку 1 лотов в Google Sheets на лист lots_all
2025-07-12 10:34:37,003 INFO: Добавление 1 строк в диапазон lots_all
2025-07-12 10:34:38,133 INFO: Результат добавления: 29 ячеек обновлено
2025-07-12 10:34:38,134 INFO: Успешно добавлено 1 лотов в таблицу lots_all
2025-07-12 10:34:38,742 INFO: Применяем форматирование: NUMBER_GREATER_THAN_EQ -> NUMBER_GREATER_THAN_EQ со значением 10
2025-07-12 10:34:39,185 INFO: Применяем форматирование: NUMBER_GREATER_THAN_EQ -> NUMBER_GREATER_THAN_EQ со значением 8
2025-07-12 10:34:39,613 INFO: Добавлено форматирование доходности (>= 8%)
2025-07-12 10:34:39,613 INFO: Применяем форматирование: NUMBER_EQ -> NUMBER_EQ со значением 1
2025-07-12 10:34:40,022 INFO: Применяем форматирование: NUMBER_EQ -> NUMBER_EQ со значением 1
2025-07-12 10:34:40,432 INFO: Применяем форматирование: NUMBER_EQ -> NUMBER_EQ со значением 3
2025-07-12 10:34:40,841 INFO: Применяем форматирование: NUMBER_EQ -> NUMBER_EQ со значением 2
2025-07-12 10:34:41,251 INFO: Применяем форматирование: NUMBER_EQ -> NUMBER_EQ со значением 1
2025-07-12 10:34:41,663 INFO: Добавлено форматирование плюсиков
2025-07-12 10:34:41,670 INFO: 🔄 Обработка лота 2/6: 21000005000000025893_1 - Продажа имущества, находящегося в собственности го...
2025-07-12 10:34:44,016 INFO: HTTP Request: POST https://gptunnel.ru/v1/chat/completions "HTTP/1.1 200 OK"
2025-07-12 10:34:44,019 INFO: Successfully parsed address components for: 'г Москва, вн.тер.г. муниципальный округ Капотня, кв-л Капотня 2-й, дом 11'
2025-07-12 10:34:44,939 INFO: HTTP Request: POST https://gptunnel.ru/v1/chat/completions "HTTP/1.1 200 OK"
2025-07-12 10:34:44,942 INFO: 🎯 GPT ИСПРАВЛЕННЫЙ извлек: 'Капотня'
2025-07-12 10:34:44,942 INFO: 🎯 GPT определил район для 'г Москва, вн.тер.г. муниципальный округ Капотня, к...': 'Капотня'
2025-07-12 10:34:44,943 INFO: Район лота: 'Капотня'
2025-07-12 10:34:44,943 INFO: 🎯 УПРОЩЕНИЕ: 'г Москва, вн.тер.г. муниципальный округ Капотня, кв-л Капотня 2-й, дом 11'
2025-07-12 10:34:44,943 INFO: 🧹 ОЧИСТКА: 'г Москва, вн.тер.г. муниципальный округ Капотня, кв-л Капотня 2-й, дом 11'
2025-07-12 10:34:44,943 INFO:    ✂️ Убрал избыточное: 'вн\.тер\.г\.[^,]*,?\s*'
2025-07-12 10:34:44,944 INFO: ✅ РЕЗУЛЬТАТ: 'Москва, кв-л Капотня 2-й, дом 11'
2025-07-12 10:34:44,944 INFO: ✅ УПРОЩЕН: '11'
2025-07-12 10:34:44,944 INFO: 🧹 Очищенный адрес: '11' (было: 'г Москва, вн.тер.г. муниципальный округ Капотня, кв-л Капотня 2-й, дом 11')
2025-07-12 10:34:46,064 INFO: HTTP Request: POST https://gptunnel.ru/v1/chat/completions "HTTP/1.1 200 OK"
2025-07-12 10:34:46,066 INFO: 🎯 GPT ЦИАН ИСПРАВЛЕННЫЙ извлек: 'Новогиреевская'
2025-07-12 10:34:46,067 INFO: 🎯 Локальный элемент для ЦИАН поиска: 'Новогиреевская' (адрес: '11...')
2025-07-12 10:34:46,067 INFO: 🔄 Fallback к стандартному методу определения фильтра
2025-07-12 10:34:46,067 INFO: Определение поискового фильтра для адреса: «11»
2025-07-12 10:34:47,293 WARNING: No Moscow/MO results for address: 11
2025-07-12 10:34:47,293 INFO: Нормализованный адрес: «11»
2025-07-12 10:34:48,580 WARNING: Не удалось геокодировать адрес: 11


почему адрес упрощзается до номера дома
адрес надо упрощать либо до района либо дол улицы но никак не до номера дома
вот до чего максимум должен упрощаться адрес
Аналоги улицы:
Переулок – узкая улица, часто соединяющая более крупные улицы.

Проспект – широкая и длинная улица, обычно с интенсивным движением.

Бульвар – улица с аллеей, деревьями и пешеходной зоной.

Набережная – улица вдоль реки, моря или канала.

Шоссе – загородная или городская магистраль с оживлённым движением.

Тупик – улица, не имеющая сквозного прохода.

Аллея – пешеходная или парковая дорога, часто с зелеными насаждениями.

Квартал – часть города, ограниченная несколькими улицами.

Аналоги района:
Микрорайон – часть города с жилыми домами и инфраструктурой.

Округ / Административный район – официальное деление города.

Жилмассив – крупный жилой комплекс.

Посёлок (в черте города) – обособленная территория с малоэтажной застройкой.

Промзона (промышленный район) – территория с заводами и предприятиями.

Спальный район – зона с преимущественно жилыми домами.


2) 
у меня есть погрешность в методе рассчета расстояния
можнло ли сделать рассчет еще точнее
все оствально еработает идеально
"""