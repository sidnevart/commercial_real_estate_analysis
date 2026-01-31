"""
Геокодирование адресов с подтверждением через геометку

Использует несколько источников:
1. Yandex Geocoder (если есть API ключ)
2. Nominatim (OpenStreetMap)
3. Photon

Обеспечивает нормализацию адреса и получение координат.
"""

import logging
import asyncio
from typing import Optional, Tuple, Dict, Any
from dataclasses import dataclass

from core.config import CONFIG

logger = logging.getLogger(__name__)


@dataclass
class GeocodingResult:
    """Результат геокодирования"""
    success: bool
    normalized_address: str = ""
    latitude: float = 0.0
    longitude: float = 0.0
    district: str = ""
    city: str = ""
    error_message: str = ""
    source: str = ""  # Какой геокодер использовался
    
    @property
    def coords(self) -> Tuple[float, float]:
        return (self.latitude, self.longitude)
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            'success': self.success,
            'normalized_address': self.normalized_address,
            'latitude': self.latitude,
            'longitude': self.longitude,
            'district': self.district,
            'city': self.city,
            'source': self.source,
        }


class GeocoderService:
    """Сервис геокодирования с fallback на несколько источников"""
    
    def __init__(self):
        self._yandex_api_key = CONFIG.get('yandex_geocoder_api_key')
        self._cache: Dict[str, GeocodingResult] = {}
    
    async def geocode(self, address: str) -> GeocodingResult:
        """
        Геокодирование адреса с кэшированием
        
        Args:
            address: Исходный адрес
            
        Returns:
            GeocodingResult с координатами или ошибкой
        """
        if not address or not address.strip():
            return GeocodingResult(
                success=False,
                error_message="Пустой адрес"
            )
        
        address = address.strip()
        
        # Проверяем кэш
        cache_key = address.lower()
        if cache_key in self._cache:
            logger.debug(f"Geocoding cache hit: {address}")
            return self._cache[cache_key]
        
        # Пробуем Yandex Geocoder (если есть ключ)
        if self._yandex_api_key:
            result = await self._geocode_yandex(address)
            if result.success:
                self._cache[cache_key] = result
                return result
        
        # Fallback на существующий geo_utils
        result = await self._geocode_osm(address)
        if result.success:
            self._cache[cache_key] = result
            return result
        
        # Ничего не нашли
        return GeocodingResult(
            success=False,
            error_message="Не удалось определить координаты адреса"
        )
    
    async def _geocode_yandex(self, address: str) -> GeocodingResult:
        """Геокодирование через Yandex API"""
        try:
            import aiohttp
            
            url = "https://geocode-maps.yandex.ru/1.x/"
            params = {
                'apikey': self._yandex_api_key,
                'geocode': address,
                'format': 'json',
                'results': 1,
                'lang': 'ru_RU'
            }
            
            async with aiohttp.ClientSession() as session:
                async with session.get(url, params=params, timeout=10) as response:
                    if response.status != 200:
                        logger.warning(f"Yandex geocoder error: {response.status}")
                        return GeocodingResult(success=False)
                    
                    data = await response.json()
            
            # Парсим ответ
            features = data.get('response', {}).get('GeoObjectCollection', {}).get('featureMember', [])
            
            if not features:
                return GeocodingResult(success=False)
            
            geo_object = features[0]['GeoObject']
            
            # Координаты
            pos = geo_object['Point']['pos'].split()
            lon, lat = float(pos[0]), float(pos[1])
            
            # Нормализованный адрес
            normalized = geo_object['metaDataProperty']['GeocoderMetaData']['text']
            
            # Компоненты адреса
            components = geo_object['metaDataProperty']['GeocoderMetaData'].get('Address', {}).get('Components', [])
            
            city = ""
            district = ""
            for comp in components:
                kind = comp.get('kind', '')
                name = comp.get('name', '')
                if kind == 'locality':
                    city = name
                elif kind == 'district':
                    district = name
            
            return GeocodingResult(
                success=True,
                normalized_address=normalized,
                latitude=lat,
                longitude=lon,
                city=city,
                district=district,
                source='yandex'
            )
            
        except Exception as e:
            logger.error(f"Yandex geocoding error: {e}")
            return GeocodingResult(success=False, error_message=str(e))
    
    async def _geocode_osm(self, address: str) -> GeocodingResult:
        """Геокодирование через OSM (Nominatim) - используем существующий geo_utils"""
        try:
            # Используем существующую функцию из parser/geo_utils.py
            from parser.geo_utils import geocode_address_enhanced
            
            # geocode_address_enhanced возвращает (lon, lat) или None
            result = await asyncio.to_thread(geocode_address_enhanced, address)
            
            if result is None:
                return GeocodingResult(success=False)
            
            lon, lat = result
            
            # Пробуем получить нормализованный адрес
            normalized = await self._reverse_geocode_osm(lat, lon)
            
            return GeocodingResult(
                success=True,
                normalized_address=normalized or address,
                latitude=lat,
                longitude=lon,
                source='osm'
            )
            
        except Exception as e:
            logger.error(f"OSM geocoding error: {e}")
            return GeocodingResult(success=False, error_message=str(e))
    
    async def _reverse_geocode_osm(self, lat: float, lon: float) -> Optional[str]:
        """Обратное геокодирование для получения нормализованного адреса"""
        try:
            from geopy.geocoders import Nominatim
            
            geolocator = Nominatim(user_agent="commercial_real_estate_mvp/1.0", timeout=10)
            
            location = await asyncio.to_thread(
                geolocator.reverse,
                (lat, lon),
                language='ru'
            )
            
            if location:
                return location.address
            return None
            
        except Exception as e:
            logger.debug(f"Reverse geocoding error: {e}")
            return None
    
    def clear_cache(self):
        """Очистка кэша геокодирования"""
        self._cache.clear()
        logger.info("Geocoding cache cleared")


# Глобальный экземпляр
geocoder_service = GeocoderService()


async def geocode_address(address: str) -> GeocodingResult:
    """Shortcut для геокодирования"""
    return await geocoder_service.geocode(address)
