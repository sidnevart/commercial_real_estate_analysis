
import asyncio
import logging
import sys
import os
import time
import random
import pickle
import re
import math
import statistics
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from parser.offers_cache import offers_cache
from typing import Dict, List, Any, Optional, Tuple
from collections import defaultdict
from datetime import datetime


from core.models import Lot, Offer
from core.config import CONFIG
from core.deduplication_db import dedup_db

from parser.torgi_async import fetch_lots
from parser.cian_parser_v2 import CianParserV2
from parser.google_sheets import push_lots, push_offers, push_district_stats, setup_all_headers
from parser.format_table import apply_all_formatting

from collections import defaultdict
from parser.gpt_classifier import PropertyClassification
from parser.gpt_classifier import classify_property


from bot.bot_service import bot_service

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

district_price_stats = {}

try:
    from yandex_geocoder import Client as YandexClient

    # Ключ никогда не храним в коде: читаем из окружения или конфигурации
    _yandex_key = os.getenv("YANDEX_GEOCODER_API_KEY") or CONFIG.get("yandex_geocoder_api_key")
    if _yandex_key:
        YANDEX_GEOCODER_AVAILABLE = True
        yandex_client = YandexClient(_yandex_key)
        logger.info("✅ Yandex Geocoder инициализирован")
    else:
        YANDEX_GEOCODER_AVAILABLE = False
        yandex_client = None
        logger.warning("⚠️ Yandex Geocoder API-ключ не задан (YANDEX_GEOCODER_API_KEY)")
except ImportError:
    YANDEX_GEOCODER_AVAILABLE = False
    yandex_client = None
    logger.warning("⚠️ Yandex Geocoder не установлен")

_yandex_geocoding_cache = {}

# Таймаут на обработку одного лота (в секундах)
LOT_PROCESSING_TIMEOUT = 300  # 5 минут максимум на один лот
LOT_ABORT_GRACE_SEC = float(os.getenv("CIAN_ABORT_GRACE_SEC", "10"))
_lot_executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="daily_cian")


class LotProcessingTimeoutError(RuntimeError):
    """Daily parser could not stop the owned browser work within its budget."""


@dataclass(frozen=True)
class ParserRunOptions:
    """Bounded execution contract shared by scheduler and deploy smoke."""

    max_torgi_pages: int = 20
    production_mode: bool = False
    max_lots: Optional[int] = None
    max_cian_pages: int = 3
    persist: bool = True
    notify: bool = True


async def process_lot_with_timeout(lot: Lot, parser: CianParserV2, max_pages: int = 999, timeout: int = LOT_PROCESSING_TIMEOUT) -> Tuple[List[Offer], List[Offer]]:
    """Обертка для обработки лота с таймаутом для предотвращения зависаний"""
    loop = asyncio.get_running_loop()
    future = loop.run_in_executor(
        _lot_executor,
        process_lot_with_smart_pagination,
        lot,
        parser,
        max_pages,
    )
    try:
        return await asyncio.wait_for(asyncio.shield(future), timeout=timeout)
    except asyncio.TimeoutError:
        logger.error(f"⏰ ТАЙМАУТ: обработка лота {lot.id} превысила {timeout} секунд")
        runtime = getattr(parser, "_chrome_runtime", None)
        if runtime is not None:
            runtime.abort_current(
                reason=f"daily lot timeout {lot.id}",
                expected_generation=getattr(runtime, "generation", None),
            )
        try:
            await asyncio.wait_for(asyncio.shield(future), timeout=LOT_ABORT_GRACE_SEC)
        except (asyncio.TimeoutError, Exception):
            pass
        raise LotProcessingTimeoutError(
            f"lot {lot.id} exceeded {timeout}s and its browser work was aborted"
        )
    except Exception as e:
        logger.error(f"❌ Ошибка в process_lot_with_timeout для лота {lot.id}: {e}")
        return [], []


def process_lot_with_smart_pagination(lot: Lot, parser: CianParserV2, max_pages: int = 999) -> Tuple[List[Offer], List[Offer]]:
    logger.info(f"🔍 Обработка лота: {lot.name}")
    logger.info(f"📍 Адрес: {lot.address}")
    logger.info(f"📐 Площадь: {lot.area} м²")
    
    try:
        lot.district, city = parser.extract_district_and_city(lot.address)
        district = lot.district 
        logger.info(f"🏘️ Район лота: {lot.district}")
        
        sale_offers, rent_offers = parser.parse_offers_from_address(
            address=lot.address,
            lot_property_category=lot.property_category,
            lot_area=lot.area,
            lot_uuid=str(lot.uuid),
            max_pages=max_pages
        )
        
        offers_need_filtering_sale = sum(1 for offer in sale_offers if getattr(offer, 'distance_to_lot', 0.0) == 0.0)
        offers_need_filtering_rent = sum(1 for offer in rent_offers if getattr(offer, 'distance_to_lot', 0.0) == 0.0)
        
        if offers_need_filtering_sale > 0 or offers_need_filtering_rent > 0:
            logger.info(f"🔄 Дополнительная фильтрация: продажа={offers_need_filtering_sale}, аренда={offers_need_filtering_rent}")
            
            lot_coords = yandex_geocode_address(lot.address)
            if lot_coords:
                filtered_sale_offers = filter_offers_by_distance(sale_offers, lot_coords, 2.0)
                filtered_rent_offers = filter_offers_by_distance(rent_offers, lot_coords, 2.0)
            else:
                filtered_sale_offers = sale_offers
                filtered_rent_offers = rent_offers
        else:
            filtered_sale_offers = [offer for offer in sale_offers if getattr(offer, 'distance_to_lot', 0.0) <= 2.0]
            filtered_rent_offers = [offer for offer in rent_offers if getattr(offer, 'distance_to_lot', 0.0) <= 2.0]
            
            logger.info(f"📊 Отфильтровано по расстоянию: продажа {len(filtered_sale_offers)}/{len(sale_offers)}, аренда {len(filtered_rent_offers)}/{len(rent_offers)}")
        
        return filtered_sale_offers, filtered_rent_offers
        
    except Exception as e:
        logger.error(f"❌ Ошибка обработки лота {lot.id}: {e}")
        return [], []

def normalize_address_for_yandex_geocoder(address: str) -> str:
    # Удаляем префиксы города
    address = re.sub(r'^(г\.?|город)\s+', '', address, flags=re.IGNORECASE)
    
    # Проверяем, есть ли уже город в адресе
    has_city = bool(re.search(r'(москва|санкт-петербург|петербург)', address, flags=re.IGNORECASE))
    
    mo_match = re.search(r'муниципальный округ\s+([А-Яа-яA-Za-z\- ]+)', address, flags=re.IGNORECASE)
    raion_match = re.search(r'район\s+([А-Яа-яA-Za-z\- ]+)', address, flags=re.IGNORECASE)
    vnterg_match = re.search(r'вн\.?тер\.?г\.?\s*', address, flags=re.IGNORECASE)
    
    district = ""
    if mo_match:
        district = mo_match.group(1).strip()
        address = re.sub(r'вн\.?тер\.?г\.?\s*муниципальный округ\s+[А-Яа-яA-Za-z\- ]+,?\s*', '', address, flags=re.IGNORECASE)
    elif raion_match:
        district = raion_match.group(1).strip()
        address = re.sub(r'район\s+[А-Яа-яA-Za-z\- ]+,?\s*', '', address, flags=re.IGNORECASE)
    elif vnterg_match:
        address = re.sub(r'вн\.?тер\.?г\.?,?\s*', '', address, flags=re.IGNORECASE)
    
    street_match = re.search(r'(улица|ул\.|проспект|пр-т|проезд|бульвар|шоссе|переулок|пл\.|набережная|аллея)\s*([А-Яа-яA-Za-z0-9\- ]+)', address, flags=re.IGNORECASE)
    street = ""
    if street_match:
        street = street_match.group(2).strip()
        street_full = f"{street_match.group(2).strip()}"
        address = re.sub(r'(улица|ул\.|проспект|пр-т|проезд|бульвар|шоссе|переулок|пл\.|набережная|аллея)\s*[А-Яа-яA-Za-z0-9\- ]+,?\s*', '', address, flags=re.IGNORECASE, count=1)
    else:
        street_full = ""
    
    address = address.strip(", ")
    
    # Добавляем Москву ТОЛЬКО если города ещё нет в адресе
    parts = [] if has_city else ["Москва"]
    if district:
        parts.append(f"{district} район")
    if street:
        parts.append(street)
    elif street_full:
        parts.append(street_full)
    if address:
        parts.append(address)
    
    return ', '.join(parts)  

def yandex_geocode_address(address: str) -> Optional[Tuple[float, float]]:
    if not YANDEX_GEOCODER_AVAILABLE or not yandex_client:
        logger.debug(f"❌ Yandex Geocoder недоступен для {address}")
        return None

    norm_address = normalize_address_for_yandex_geocoder(address)

    if norm_address in _yandex_geocoding_cache:
        cached_result = _yandex_geocoding_cache[norm_address]
        if cached_result:
            logger.debug(f"💾 Кеш геокодирования: {norm_address} → {cached_result}")
        else:
            logger.debug(f"💾 Кеш: геокодирование ранее не удалось для {norm_address}")
        return cached_result
    
    try:
        logger.info(f"🌍 Геокодирование: {norm_address}")
        coordinates = yandex_client.coordinates(norm_address)
        
        if coordinates:
            lon, lat = coordinates
            if 35.0 <= lon <= 45.0 and 54.0 <= lat <= 57.0:
                
                result = (float(lon), float(lat))
                _yandex_geocoding_cache[norm_address] = result
                logger.info(f"✅ Геокодирование успешно: {norm_address} → {lat:.6f}, {lon:.6f}")
                return result
            else:
                logger.warning(f"❌ Координаты вне региона: {norm_address} → {lat:.6f}, {lon:.6f}")
        
        _yandex_geocoding_cache[norm_address] = None
        logger.warning(f"❌ Геокодирование неудачно: {norm_address}")
        return None
        
    except Exception as e:
        logger.warning(f"❌ Ошибка геокодирования '{norm_address}': {e}")
        _yandex_geocoding_cache[norm_address] = None
        return None

def calculate_distance_vincenty(coords1: Tuple[float, float], coords2: Tuple[float, float]) -> float:
    lon1, lat1 = coords1
    lon2, lat2 = coords2
    
    if abs(lat1 - lat2) < 1e-12 and abs(lon1 - lon2) < 1e-12:
        return 0.0
    
    a = 6378137.0             
    b = 6356752.314245179      
    f = 1 / 298.257223563      
    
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
            return 0.0
        
        cos_sigma = sin_U1 * sin_U2 + cos_U1 * cos_U2 * cos_lambda
        
        sigma = math.atan2(sin_sigma, cos_sigma)
        
        sin_alpha = cos_U1 * cos_U2 * sin_lambda / sin_sigma
        cos_2alpha = 1 - sin_alpha ** 2
        
        if cos_2alpha == 0:
            cos_2sigma_m = 0
        else:
            cos_2sigma_m = cos_sigma - 2 * sin_U1 * sin_U2 / cos_2alpha
        
        C = f / 16 * cos_2alpha * (4 + f * (4 - 3 * cos_2alpha))
        lambda_prev = lambda_val
        lambda_val = L + (1 - C) * f * sin_alpha * (sigma + C * sin_sigma * 
                         (cos_2sigma_m + C * cos_sigma * (-1 + 2 * cos_2sigma_m ** 2)))
        
        iter_limit -= 1
    
    if iter_limit == 0:
        return 0.0
    
    u_2 = cos_2alpha * (a ** 2 - b ** 2) / (b ** 2)
    A = 1 + u_2 / 16384 * (4096 + u_2 * (-768 + u_2 * (320 - 175 * u_2)))
    B = u_2 / 1024 * (256 + u_2 * (-128 + u_2 * (74 - 47 * u_2)))
    
    delta_sigma = B * sin_sigma * (cos_2sigma_m + B / 4 * (cos_sigma * 
                  (-1 + 2 * cos_2sigma_m ** 2) - B / 6 * cos_2sigma_m * 
                  (-3 + 4 * sin_sigma ** 2) * (-3 + 4 * cos_2sigma_m ** 2)))
    
    distance = b * A * (sigma - delta_sigma)
    
    return distance / 1000.0  





def filter_offers_by_distance(offers: List[Offer], lot_coords: Tuple[float, float], max_distance_km: float = 7.0) -> List[Offer]:
    filtered_offers = []
    geocoding_requests = 0
    max_geocoding_requests = 1000
    recalculated_count = 0
    cache_updates = 0
    
    logger.info(f"🔍 Фильтрация {len(offers)} объявлений по расстоянию (макс. {max_distance_km} км)")
    
    for offer in offers:
        if geocoding_requests >= max_geocoding_requests:
            logger.warning(f"⚠️ Достигнут лимит геокодирования ({max_geocoding_requests})")
            break
        
        current_distance = getattr(offer, 'distance_to_lot', 0.0)
        
        if current_distance == 0.0:
            logger.info(f"🔄 Пересчет расстояния для {offer.id}")
            
            offer_coords = yandex_geocode_address(offer.address)
            geocoding_requests += 1
            recalculated_count += 1
            
            if offer_coords:
                distance = calculate_distance_vincenty(lot_coords, offer_coords)
                offer.distance_to_lot = distance
                
                try:
                    from parser.offers_cache import offers_cache
                    offers_cache.update_offer_distance(offer.id, distance)
                    cache_updates += 1
                    logger.info(f"💾 Расстояние обновлено в кеше: {offer.id} = {distance:.2f} км")
                except Exception as cache_error:
                    logger.warning(f"⚠️ Ошибка обновления кеша: {cache_error}")
                
                logger.info(f"✅ Пересчитано: {offer.id} = {distance:.2f} км")
            else:
                logger.warning(f"❌ Не удалось геокодировать: {offer.address}")
                fallback_distance = random.uniform(2.0, 6.0)
                offer.distance_to_lot = fallback_distance
                
                try:
                    from parser.offers_cache import offers_cache
                    offers_cache.update_offer_distance(offer.id, fallback_distance)
                    cache_updates += 1
                    logger.debug(f"💾 Псевдо-расстояние сохранено в кеше: {offer.id} = {fallback_distance:.2f} км")
                except Exception as cache_error:
                    logger.warning(f"⚠️ Ошибка сохранения псевдо-расстояния: {cache_error}")
        else:
            logger.debug(f"💾 Используется кешированное расстояние: {offer.id} = {current_distance:.2f} км")
        
        if offer.distance_to_lot <= max_distance_km:
            filtered_offers.append(offer)
            logger.debug(f"✅ Принято: {offer.id} ({offer.distance_to_lot:.2f} км)")
        else:
            logger.debug(f"❌ Отклонено: {offer.id} ({offer.distance_to_lot:.2f} км > {max_distance_km} км)")
    
    logger.info(f"📊 Фильтрация завершена:")
    logger.info(f"   • Пересчитано расстояний: {recalculated_count}")
    logger.info(f"   • Обновлений кеша: {cache_updates}")
    logger.info(f"   • Принято объявлений: {len(filtered_offers)} из {len(offers)}")
    
    return filtered_offers



def calculate_lot_metrics(lot: Lot, all_sale_offers: List[Offer], all_rent_offers: List[Offer], cian_parser: CianParserV2):
    """ИСПРАВЛЕНО: Рассчитывает метрики лота с логикой подвальных помещений"""
    
    def is_valid_offer(offer):
        return (offer.area > 0 and 
                offer.price > 0 and 
                hasattr(offer, 'distance_to_lot') and 
                offer.distance_to_lot is not None and
                offer.distance_to_lot <= 2.0)
    
    def check_if_basement_lot(lot_description: str) -> bool:
        """Проверяет, является ли лот подвальным/полуподвальным"""
        if not lot_description:
            return False
        
        description_lower = lot_description.lower()
        basement_keywords = [
            'подвал', 'полуподвал', 'цокольный этаж', 'цоколь',
            'подвальное помещение', 'полуподвальное помещение',
            'цокольное помещение', 'подземный этаж', 'минус 1 этаж',
            '-1 этаж', 'этаж -1', 'подземный уровень'
        ]
        
        return any(keyword in description_lower for keyword in basement_keywords)
    
    def check_if_basement_offer(offer_address: str) -> bool:
        """Проверяет, является ли объявление подвальным"""
        if not offer_address:
            return False
            
        address_lower = offer_address.lower()
        basement_keywords = [
            'подвал', 'полуподвал', 'цокольный', 'цоколь',
            'подвальное', 'полуподвальное', 'цокольное',
            'подземный', 'минус 1', '-1', 'этаж -1'
        ]
        
        return any(keyword in address_lower for keyword in basement_keywords)
    
    valid_sale_offers = [o for o in all_sale_offers if is_valid_offer(o)]
    valid_rent_offers = [o for o in all_rent_offers if is_valid_offer(o)]
    
    purchase_price = lot.price
    holding_years = 5
    months_rented_per_year = 11
    expense_ratio = 0.1
    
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
    
    lot.sale_offers_count = len(all_sale_offers)
    lot.rent_offers_count = len(all_rent_offers)
    lot.filtered_sale_offers_count = len(valid_sale_offers)
    lot.filtered_rent_offers_count = len(valid_rent_offers)
    
    lot_description = f"{lot.name} {lot.address}"
    is_basement_lot_flag = check_if_basement_lot(lot_description)
    
    if is_basement_lot_flag:
        logger.info(f"🏠 Лот {lot.id} определен как подвальный/полуподвальный")
    
    if valid_sale_offers:
        sale_prices_per_sqm = [offer.price / offer.area for offer in valid_sale_offers]
        
        if sale_prices_per_sqm:
            lot.market_price_per_sqm = statistics.median(sale_prices_per_sqm)
            lot.market_value = lot.market_price_per_sqm * lot.area
            lot.capitalization_rub = lot.market_value - lot.price
            lot.capitalization_percent = (lot.capitalization_rub / lot.price) if lot.price > 0 else 0

        sale_prices_without_offices = [
            o.price / o.area for o in valid_sale_offers
            if o.area > 0 and not cian_parser._is_target_offer_type(o)
        ]
        if sale_prices_without_offices:
            market_value_without_offices = statistics.median(sale_prices_without_offices) * lot.area
            lot.capitalization_without_offices = market_value_without_offices - lot.price
            lot.capitalization_without_offices_percent = (lot.capitalization_without_offices / lot.price) if lot.price > 0 else 0
        else:
            lot.capitalization_without_offices = 0
            lot.capitalization_without_offices_percent = 0


    else:
        lot.market_value = 0
        lot.capitalization_rub = 0
        lot.capitalization_percent = 0
        lot.market_value_method = "no_sales_data"
    
    if valid_rent_offers:
        rent_prices_per_sqm = [offer.price / offer.area for offer in valid_rent_offers]
        
        if rent_prices_per_sqm:
            lot.average_rent_price_per_sqm = statistics.median(rent_prices_per_sqm)

            if is_basement_lot_flag:
                basement_offers_count = sum(1 for offer in valid_sale_offers if check_if_basement_offer(offer.address))
                
                logger.info(f"📊 Найдено {basement_offers_count} подвальных объявлений из {len(valid_sale_offers)}")
                
                if basement_offers_count == 0:
                    lot.average_rent_price_per_sqm = lot.average_rent_price_per_sqm / 2
                    lot.monthly_gap = lot.average_rent_price_per_sqm * lot.area
                    net_monthly_income = lot.monthly_gap
                    lot.annual_income = net_monthly_income * months_rented_per_year
                
                    lot.annual_yield_percent = (lot.annual_income / lot.price) if lot.price > 0 else 0

                    lot.market_value_method = "cian_median_basement_corrected"
                    
                    logger.info(f"🔻 КОРРЕКЦИЯ ДЛЯ ПОДВАЛА: {lot.average_rent_price_per_sqm:,.0f} → {(lot.average_rent_price_per_sqm/2):,.0f} ₽")
                else:
                    lot.market_value_method = "cian_median_with_basement_offers"
            else:
                lot.market_value_method = "cian_median"
                lot.monthly_gap = lot.average_rent_price_per_sqm * lot.area
                net_monthly_income = lot.monthly_gap
                lot.annual_income = net_monthly_income * months_rented_per_year
                lot.annual_yield_percent = (lot.annual_income / lot.price) if lot.price > 0 else 0
    else:
        lot.monthly_gap = 0
        lot.annual_yield_percent = 0
        lot.annual_income = 0
        lot.average_rent_price_per_sqm = 0


    
    
    RENTAL_YIELD_THRESHOLD = 0.20 
    CAPITALIZATION_THRESHOLD = 0.15  
    
    rental_plus = lot.annual_yield_percent >= RENTAL_YIELD_THRESHOLD
    capitalization_plus = lot.capitalization_percent >= CAPITALIZATION_THRESHOLD
    
    lot.plus_rental = 1 if rental_plus else 0
    lot.plus_sale = 1 if capitalization_plus else 0
    lot.plus_count = lot.plus_rental + lot.plus_sale
    
    if lot.plus_count == 2:
        lot.status = "excellent"
    elif lot.plus_count == 1:
        lot.status = "good"
    elif lot.capitalization_percent > 0 or lot.annual_yield_percent > 0.05:
        lot.status = "acceptable"
    else:
        lot.status = "poor"
    
    logger.info(
        f"📊 Лот {lot.id}: "
        f"доходность {lot.annual_yield_percent*100:.1f}% "
        f"(порог {RENTAL_YIELD_THRESHOLD*100:.0f}%), "
        f"капитализация {lot.capitalization_percent*100:.1f}% "
        f"(порог {CAPITALIZATION_THRESHOLD*100:.0f}%), "
        f"статус: {lot.status}"
    )
    
    if is_basement_lot_flag:
        logger.info(f"🏠 Подвальный лот: метод оценки = {lot.market_value_method}")

def save_progress_checkpoint(lots: List[Lot], processed_indices: List[int], offers_by_district: Dict[str, List[Offer]]):
    try:
        timestamp = int(time.time())
        checkpoint_file = f"checkpoint_v2_{timestamp}.pkl"
        
        checkpoint_data = {
            'lots': lots,
            'processed_indices': processed_indices,
            'offers_by_district': offers_by_district,
            'timestamp': timestamp,
            'version': 'v2'
        }
        
        with open(checkpoint_file, 'wb') as f:
            pickle.dump(checkpoint_data, f)
        
        logger.info(f"💾 Чекпоинт сохранен: {checkpoint_file}")
        
        checkpoint_files = sorted([f for f in os.listdir('.') if f.startswith('checkpoint_v2_')], 
                                 key=lambda x: os.path.getmtime(x), reverse=True)
        
        for old_file in checkpoint_files[3:]:
            try:
                os.remove(old_file)
                logger.debug(f"Удален старый чекпоинт: {old_file}")
            except:
                pass
                
    except Exception as e:
        logger.error(f"❌ Ошибка сохранения чекпоинта: {e}")

def load_checkpoint() -> Optional[Dict[str, Any]]:
    try:
        checkpoint_files = sorted([f for f in os.listdir('.') if f.startswith('checkpoint_v2_')], 
                                 key=lambda x: os.path.getmtime(x), reverse=True)
        
        if not checkpoint_files:
            logger.info("🔍 Чекпоинты v2 не найдены")
            return None
        
        latest_checkpoint = checkpoint_files[0]
        logger.info(f"🔄 Загружаем чекпоинт: {latest_checkpoint}")
        
        with open(latest_checkpoint, 'rb') as f:
            checkpoint_data = pickle.load(f)
        
        if checkpoint_data.get('version') != 'v2':
            logger.warning("⚠️ Чекпоинт не версии v2, пропускаем")
            return None
            
        return checkpoint_data
        
    except Exception as e:
        logger.error(f"❌ Ошибка загрузки чекпоинта: {e}")
        return None



async def main_v2(
    max_pages: int = 20,
    production_mode: bool = False,
    *,
    options: Optional[ParserRunOptions] = None,
):
    try:
        options = options or ParserRunOptions(
            max_torgi_pages=max_pages,
            production_mode=production_mode,
        )
        max_pages = options.max_torgi_pages
        production_mode = options.production_mode
        logger.info("🚀 ЗАПУСК ИСПРАВЛЕННОГО MAIN_V2")
        logger.info("=" * 80)

        # CianParserV2 obtains the shared ChromeSingleton lazily.  Initializing
        # the historical pool here created two extra browsers before the real
        # parser and made the daily path diverge from /market and /evaluate.
        logger.info("🚀 Общий Chrome будет инициализирован при первом лоте...")
        
        if options.notify:
            bot_service.initialize()

        if options.persist:
            setup_all_headers()
        
        if production_mode:
            logger.info("🔥 PRODUCTION РЕЖИМ: обрабатываем все 20 страниц")
            max_pages = 20
        else:
            logger.info(f"🧪 ТЕСТОВЫЙ РЕЖИМ: обрабатываем {max_pages} страниц")
        
        resume_from_checkpoint = "--resume" in sys.argv and not production_mode
        
        all_sale_offers = []
        all_rent_offers = []
        offers_by_district = defaultdict(list)
        district_offer_count = defaultdict(int)
        processed_lots = []
        
        if resume_from_checkpoint:
            checkpoint = load_checkpoint()
            if checkpoint:
                lots = checkpoint['lots']
                processed_indices = set(checkpoint['processed_indices'])
                offers_by_district = defaultdict(list, checkpoint.get('offers_by_district', {}))
                start_idx = max(processed_indices) + 1 if processed_indices else 0
                
                logger.info(f"🔄 Восстановлено из чекпоинта: {len(lots)} лотов, начинаем с {start_idx}")
            else:
                lots = await fetch_lots(max_pages, strict=True)
                processed_indices = set()
                start_idx = 0
        else:
            logger.info("📥 Загружаем лоты с торгов...")
            lots = await fetch_lots(max_pages, strict=True)
            processed_indices = set()
            start_idx = 0
        
        logger.info(f"✅ Получено {len(lots)} лотов для обработки")
        if not lots:
            raise RuntimeError(
                "Источник Torgi вернул 0 подходящих лотов; Chrome и Google Sheets запись не запускались"
            )
        
        new_lots = []
        if production_mode:
            updated_lots = []
            retry_lots = []
            duplicate_count = 0
            
            logger.info("🔍 Проверка дубликатов лотов...")
            
            for lot in lots:
                is_duplicate, info = dedup_db.is_duplicate(lot)
                
                if is_duplicate:
                    existing_id = (info or {}).get("lot_id", lot.id)
                    if not dedup_db.has_analytics(existing_id):
                        retry_lots.append(lot)
                        logger.info(
                            f"🔁 Повтор незавершённого лота: {lot.id} - {lot.name[:50]}..."
                        )
                    else:
                        duplicate_count += 1
                        if duplicate_count <= 5:
                            logger.info(f"🔄 Дубликат: {lot.id} - {lot.name[:50]}...")
                else:
                    if info and info.get("price_changed"):
                        updated_lots.append(lot)
                        dedup_db.mark_processed(
                            info.get("lot_id", lot.id), has_analytics=False
                        )
                        logger.info(f"💰 Цена изменилась: {lot.id} - {info['old_price']:,.0f} → {lot.price:,.0f}")
                    else:
                        new_lots.append(lot)
            
            logger.info(f"📊 Результаты дедупликации:")
            logger.info(f"   • Новых лотов: {len(new_lots)}")
            logger.info(f"   • Обновленных лотов: {len(updated_lots)}")
            logger.info(f"   • Повтор незавершённых: {len(retry_lots)}")
            logger.info(f"   • Дубликатов: {duplicate_count}")
            
            lots_to_process = new_lots + updated_lots + retry_lots
            
            if not lots_to_process:
                logger.info("✅ Нет новых лотов для обработки")
                if bot_service.is_enabled():
                    await bot_service.send_daily_summary(0, 0)
                return
            
            logger.info(f"🔄 Обработка {len(lots_to_process)} лотов после дедупликации...")
            lots = lots_to_process
            start_idx = 0
        else:
            new_lots = lots

        if options.max_lots is not None:
            lots = lots[: max(0, options.max_lots)]
            logger.info("🧪 Ограничение run options: обрабатываем %s лот(а)", len(lots))
        
        logger.info("🔧 Инициализация CianParserV2...")
        cian_parser = CianParserV2()
        
        lot_save_interval = 5
        
        for i, lot in enumerate(lots[start_idx:], start_idx):
            if i in processed_indices:
                continue
            
            offers_cache.recalculate_districts_in_cache(lot.address, lot.area, 'sale', cian_parser)
            offers_cache.recalculate_districts_in_cache(lot.address, lot.area, 'rent', cian_parser)

            
            logger.info(f"\n{'='*60}")
            logger.info(f"📦 ЛОТ {i+1}/{len(lots)}")
            logger.info(f"{'='*60}")
            
            try:
                # Используем обертку с таймаутом для предотвращения зависаний
                result = await process_lot_with_timeout(
                    lot,
                    cian_parser,
                    max_pages=options.max_cian_pages,
                )
                
                if result is None:
                    logger.error(f"❌ process_lot_with_timeout вернул None для лота {lot.id}")
                    sale_offers, rent_offers = [], []
                else:
                    try:
                        sale_offers, rent_offers = result
                    except (TypeError, ValueError) as unpack_error:
                        logger.error(f"❌ Ошибка распаковки результата для лота {lot.id}: {unpack_error}")
                        sale_offers, rent_offers = [], []
                
                lot.sale_offers_count = len(sale_offers)
                lot.rent_offers_count = len(rent_offers)
                
                filtered_sale_offers = sale_offers
                filtered_rent_offers = rent_offers
                
                lot.filtered_sale_offers_count = len(filtered_sale_offers)
                lot.filtered_rent_offers_count = len(filtered_rent_offers)
                
                for offer in filtered_sale_offers:
                    offer.lot_uuid = str(lot.uuid) 
                    if not hasattr(offer, 'district') or not offer.district:
                        offer.district, f_city = cian_parser.extract_district_and_city(offer.address)
                
                for offer in filtered_rent_offers:
                    offer.lot_uuid = str(lot.uuid)  
                    if not hasattr(offer, 'district') or not offer.district:
                        offer.district, f_city = cian_parser.extract_district_and_city(offer.address)
                
                if filtered_sale_offers and options.persist:
                    logger.info(f"💾 НЕМЕДЛЕННОЕ сохранение {len(filtered_sale_offers)} объявлений о продаже")
                    
                    for offer in filtered_sale_offers:
                        if not hasattr(offer, 'lot_uuid') or not offer.lot_uuid:
                            offer.lot_uuid = str(lot.uuid)
                        logger.debug(f"   Продажа: ID={offer.id}, UUID={offer.lot_uuid}, area={offer.area}")
                    
                    try:
                        push_offers("cian_sale_all", filtered_sale_offers)
                        logger.info(f"✅ Успешно сохранены объявления о продаже для лота {lot.uuid}")
                    except Exception as e:
                        logger.error(f"❌ ОШИБКА при сохранении продаж: {e}")
                        import traceback
                        logger.error(f"Трейсбек: {traceback.format_exc()}")

                if filtered_rent_offers and options.persist:
                    logger.info(f"💾 НЕМЕДЛЕННОЕ сохранение {len(filtered_rent_offers)} объявлений об аренде")
                    
                    for offer in filtered_rent_offers:
                        if not hasattr(offer, 'lot_uuid') or not offer.lot_uuid:
                            offer.lot_uuid = str(lot.uuid)
                        logger.debug(f"   Аренда: ID={offer.id}, UUID={offer.lot_uuid}, area={offer.area}")
                    
                    try:
                        push_offers("cian_rent_all", filtered_rent_offers)
                        logger.info(f"✅ Успешно сохранены объявления об аренде для лота {lot.uuid}")
                    except Exception as e:
                        logger.error(f"❌ ОШИБКА при сохранении аренды: {e}")
                        import traceback
                        logger.error(f"Трейсбек: {traceback.format_exc()}")

                all_sale_offers.extend(filtered_sale_offers)
                all_rent_offers.extend(filtered_rent_offers)

                for offer in filtered_sale_offers:
                    logger.info(f"Оффер: id={offer.id}, area={offer.area}, price={offer.price}, distance={getattr(offer, 'distance_to_lot', None)}")
                    offers_by_district[offer.district].append(offer)
                    district_offer_count[offer.district] += 1

                for offer in filtered_rent_offers:
                    logger.info(f"Оффер: id={offer.id}, area={offer.area}, price={offer.price}, distance={getattr(offer, 'distance_to_lot', None)}")
                    offers_by_district[offer.district].append(offer)
                    district_offer_count[offer.district] += 1

                calculate_lot_metrics(lot, filtered_sale_offers, filtered_rent_offers, cian_parser)
                
                if CONFIG.get("gpt_analysis_enabled", True):
                    try:
                        lot.classification = await classify_property(lot)
                    except Exception as e:
                        logger.error(f"Ошибка при классификации объекта {lot.id}: {e}")
                        lot.classification = PropertyClassification()
                else:
                    lot.classification = PropertyClassification()
                
                lot.daily_lot_number = i + 1
                lot.source = 'memory'
                lot.lot_date = datetime.now().strftime('%d.%m.%Y')
                lot.category = lot.classification.category

                if options.persist:
                    push_lots([lot], "lots_all")
                    logger.info(f"✅ Сохранен лот {lot.id} в таблицу lots_all")



                processed_lots.append(lot)
                processed_indices.add(i)

                # Периодическая проверка здоровья парсера каждые 3 лота
                if (i + 1) % 3 == 0:
                    try:
                        cian_parser.driver.current_url
                        logger.debug(f"✅ Проверка драйвера после лота {i+1}: OK")
                    except Exception as health_e:
                        logger.warning(f"⚠️ Драйвер нездоров после лота {i+1}, восстанавливаем...")
                        cian_parser.refresh_session()
                
                if production_mode:
                    dedup_db.add_lot(lot)
                    dedup_db.mark_processed(lot.id, has_analytics=True)
                
                logger.info(f"✅ Лот {lot.id} обработан")
                
            except LotProcessingTimeoutError:
                logger.error("Останавливаем daily run: browser worker не завершился в срок")
                raise
            except Exception as e:
                logger.error(f"❌ Ошибка обработки лота {lot.id}: {e}")
                import traceback
                logger.error(f"❌ Трейсбек: {traceback.format_exc()}")
                continue
            
            if (i + 1) % lot_save_interval == 0:
                save_progress_checkpoint(lots, list(processed_indices), offers_by_district)
                logger.info(f"💾 Создана контрольная точка для {len(processed_lots)} лотов")
            
            await asyncio.sleep(1)
        
        
        if offers_by_district and options.persist:
            logger.info("📊 Сохраняем статистику по районам...")
            district_stats = []
            for district, offers in offers_by_district.items():
                if offers:
                    avg_price = sum(o.price for o in offers) / len(offers)
                    district_stats.append({
                        'district': district,
                        'offer_count': len(offers),
                        'avg_price': avg_price
                    })
            
            if district_stats:
                district_offer_count_dict = {d['district']: d['offer_count'] for d in district_stats}
                push_district_stats(district_offer_count_dict)
        
        if options.persist:
            logger.info("🎨 Применение форматирования к таблицам...")
            formatting_result = apply_all_formatting()
            if formatting_result is False:
                raise RuntimeError("Не удалось применить форматирование Google Sheets")
        
        # Telegram сводка
    
        if options.notify and bot_service.is_enabled() and processed_lots:
            try:
                market_yield_threshold = 15
                if market_yield_threshold > 1:
                    market_yield_threshold_decimal = market_yield_threshold / 100
                else:
                    market_yield_threshold_decimal = market_yield_threshold

                recommended_count = sum(1 for lot in processed_lots 
                                       if getattr(lot, 'annual_yield_percent', 0) >= market_yield_threshold_decimal)
                
                await bot_service.send_daily_summary(len(processed_lots), recommended_count)
                logger.info(f"📱 Отправлена ежедневная сводка: {len(processed_lots)} лотов, {recommended_count} рекомендованных")
                
            except Exception as e:
                logger.error(f"❌ Ошибка при отправке ежедневной сводки: {e}")
            
        
        if production_mode:
            stats = dedup_db.get_stats()
            logger.info(f"📊 Финальная статистика базы дедупликации: {stats}")
        
        logger.info("📊 ИТОГОВАЯ СТАТИСТИКА:")
        logger.info(f"   • Всего лотов обработано: {len(processed_lots)}")
        logger.info(f"   • Всего объявлений о продаже: {len(all_sale_offers)}")
        logger.info(f"   • Всего объявлений об аренде: {len(all_rent_offers)}")
        logger.info(f"   • Районов с объявлениями: {len(offers_by_district)}")
        
        logger.info("✅ Обработка main_v2 успешно завершена!")
        
    except Exception as e:
        logger.error(f"❌ Критическая ошибка в main_v2: {e}")
        import traceback
        logger.error(f"❌ Трейсбек: {traceback.format_exc()}")
        raise
    finally:
        try:
            if 'cian_parser' in locals():
                cian_parser.__del__()
            from parser.chrome_singleton import get_chrome
            get_chrome().quit()
        except:
            pass

if __name__ == "__main__":
    import argparse

    arg_parser = argparse.ArgumentParser(description="Run the Torgi → CIAN daily parser")
    arg_parser.add_argument("--production", action="store_true")
    arg_parser.add_argument("--max-torgi-pages", type=int, default=3)
    arg_parser.add_argument("--max-lots", type=int)
    arg_parser.add_argument("--max-cian-pages", type=int, default=3)
    arg_parser.add_argument("--no-persist", action="store_true")
    arg_parser.add_argument("--no-notify", action="store_true")
    cli = arg_parser.parse_args()

    run_options = ParserRunOptions(
        max_torgi_pages=cli.max_torgi_pages,
        production_mode=cli.production,
        max_lots=cli.max_lots,
        max_cian_pages=cli.max_cian_pages,
        persist=not cli.no_persist,
        notify=not cli.no_notify,
    )
    logger.info("🚀 Запуск main_v2 с options=%s", run_options)
    asyncio.run(main_v2(options=run_options))
