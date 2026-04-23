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
import math
import re
from typing import Optional, Tuple, Dict, Any, List
from dataclasses import dataclass

from core.config import CONFIG

logger = logging.getLogger(__name__)

_SMALL_LOCALITY_PREFIXES = (
    "дер. ",
    "д. ",
    "деревня ",
    "с. ",
    "село ",
    "пос. ",
    "поселок ",
    "посёлок ",
    "пгт ",
    "рп ",
    "рабочий поселок ",
    "рабочий посёлок ",
    # v2: добавлены дополнительные типы малых населённых пунктов
    "снт ",
    "с.н.т. ",
    "днп ",
    "д.н.п. ",
    "дпк ",
    "д.п.к. ",
    "хутор ",
    "х. ",
    "тер. ",
    "территория ",
    "мкр. ",
    "мкр ",
    "микрорайон ",
)

_SMALL_LOCALITY_EXPANSIONS = {
    "д.": "деревня",
    "дер.": "деревня",
    "пос.": "поселок",
    "с.": "село",
}


def _looks_like_small_locality(value: str) -> bool:
    normalized = (value or "").strip().lower()
    return any(normalized.startswith(prefix) for prefix in _SMALL_LOCALITY_PREFIXES)


def _extract_mo_municipality(address: str) -> str:
    text = (address or "").strip()
    if not text:
        return ""

    patterns = (
        r"городской округ\s+([а-яa-z0-9ё\-]+)",
        r"([а-яa-z0-9ё\-]+)\s+городской округ",
        r"\bг(?:ород)?\.?\s+([а-яa-z0-9ё\-]+)",
        r"\bгород\s+([а-яa-z0-9ё\-]+)",
    )
    for pattern in patterns:
        match = re.search(pattern, text, re.IGNORECASE)
        if match:
            return match.group(1).strip()
    return ""


def _extract_small_locality(address: str) -> str:
    text = (address or "").strip()
    if not text:
        return ""

    patterns = (
        r"(д\.\s*[а-яa-z0-9ё\-]+)",
        r"(деревня\s+[а-яa-z0-9ё\-]+)",
        r"(с\.\s*[а-яa-z0-9ё\-]+)",
        r"(село\s+[а-яa-z0-9ё\-]+)",
        r"(пос\.\s*[а-яa-z0-9ё\-]+)",
        r"(пос[её]лок\s+[а-яa-z0-9ё\-]+)",
        r"(пгт\s+[а-яa-z0-9ё\-]+)",
        r"(рп\s+[а-яa-z0-9ё\-]+)",
        r"(рабочий пос[её]лок\s+[а-яa-z0-9ё\-]+)",
        # v2: дополнительные типы малых населённых пунктов
        r"(снт\s+[а-яa-z0-9ё\-\"«»]+)",
        r"(с\.н\.т\.\s*[а-яa-z0-9ё\-\"«»]+)",
        r"(днп\s+[а-яa-z0-9ё\-\"«»]+)",
        r"(д\.н\.п\.\s*[а-яa-z0-9ё\-\"«»]+)",
        r"(дпк\s+[а-яa-z0-9ё\-\"«»]+)",
        r"(хутор\s+[а-яa-z0-9ё\-]+)",
        r"(\bх\.\s*[а-яa-z0-9ё\-]+)",
        r"(тер\.\s*[а-яa-z0-9ё\-\"«»]+)",
        r"(территория\s+[а-яa-z0-9ё\-\"«»]+)",
        r"(микрорайон\s+[а-яa-z0-9ё\-]+)",
        r"(мкр\.?\s+[а-яa-z0-9ё\-]+)",
    )
    for pattern in patterns:
        match = re.search(pattern, text, re.IGNORECASE)
        if match:
            return match.group(1).strip()
    return ""


def _normalize_distance_address(address: str) -> str:
    text = (address or "").strip()
    if not text:
        return ""
    for short, full in _SMALL_LOCALITY_EXPANSIONS.items():
        text = re.sub(rf"\b{re.escape(short)}\s*", f"{full} ", text, flags=re.IGNORECASE)
    text = re.sub(r"\s+", " ", text).strip(" ,.")
    return text


def _build_distance_geocode_candidates(address: str) -> List[str]:
    normalized = _normalize_distance_address(address)
    if not normalized:
        return []

    candidates: List[str] = [normalized]
    parts = [part.strip() for part in normalized.split(",") if part.strip()]
    for end in range(len(parts) - 1, 1, -1):
        candidates.append(", ".join(parts[:end]))

    municipality = _extract_mo_municipality(normalized)
    locality = _extract_small_locality(normalized)
    if municipality and locality:
        candidates.append(f"Московская область, {municipality}, {locality}")
        candidates.append(f"{municipality}, {locality}")
    elif municipality:
        candidates.append(f"Московская область, {municipality}")
        candidates.append(municipality)

    unique: List[str] = []
    seen = set()
    for candidate in candidates:
        key = candidate.lower()
        if not candidate or key in seen:
            continue
        seen.add(key)
        unique.append(candidate)
    return unique


def normalize_mo_city_and_district(address: str, city: str, district: str) -> tuple[str, str]:
    """Нормализует МО-адреса вида 'городской округ X, деревня Y'."""
    text = (address or "").lower()
    if "московская область" not in text and "московская обл" not in text and "м.о." not in text:
        return city, district

    normalized_city = (city or "").strip()
    normalized_district = (district or "").strip()
    municipality = _extract_mo_municipality(address)
    locality = _extract_small_locality(address)

    if municipality and (not normalized_city or _looks_like_small_locality(normalized_city)):
        normalized_city = municipality

    if locality and not normalized_district:
        normalized_district = locality

    return normalized_city, normalized_district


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
    yandex_unavailable: bool = False  # Yandex недоступен (лимит/ошибка)
    
    @property
    def coords(self) -> Tuple[float, float]:
        return (self.latitude, self.longitude)
    
    @property
    def quality_warning(self) -> str:
        """Предупреждение о качестве геокодирования"""
        if self.yandex_unavailable and self.source == 'osm':
            return "⚠️ Яндекс-геокодер недоступен (лимит исчерпан). Используется OSM — точность может быть ниже."
        return ""
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            'success': self.success,
            'normalized_address': self.normalized_address,
            'latitude': self.latitude,
            'longitude': self.longitude,
            'district': self.district,
            'city': self.city,
            'source': self.source,
            'yandex_unavailable': self.yandex_unavailable,
        }


def normalize_district_name(name: str) -> str:
    """
    Нормализация названия района для сопоставления с CSV.
    
    Примеры:
        'Тверской район' → 'тверской'
        'район Арбат' → 'арбат'
        'Гагаринский район' → 'гагаринский'
    """
    name = name.lower().strip()
    # Убираем "район" в любой позиции
    name = re.sub(r'\bрайон\b', '', name).strip()
    return name


def haversine_distance(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """
    Расстояние между двумя точками по формуле гаверсинуса (в км).
    
    Args:
        lat1, lon1: Координаты первой точки
        lat2, lon2: Координаты второй точки
    
    Returns:
        Расстояние в километрах
    """
    R = 6371.0  # Радиус Земли в км
    dlat = math.radians(lat2 - lat1)
    dlon = math.radians(lon2 - lon1)
    a = (math.sin(dlat / 2) ** 2 +
         math.cos(math.radians(lat1)) * math.cos(math.radians(lat2)) *
         math.sin(dlon / 2) ** 2)
    c = 2 * math.asin(math.sqrt(a))
    return R * c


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
        
        yandex_failed = False
        
        # Пробуем Yandex Geocoder (если есть ключ)
        if self._yandex_api_key:
            result = await self._geocode_yandex(address)
            if result.success:
                self._cache[cache_key] = result
                return result
            else:
                yandex_failed = True
                logger.warning(f"Yandex geocoder failed, trying OSM fallback")
        
        # Fallback на OSM
        result = await self._geocode_osm(address)
        if result.success:
            # Устанавливаем флаг что Yandex недоступен
            result.yandex_unavailable = yandex_failed
            self._cache[cache_key] = result
            return result
        
        # Ничего не нашли
        return GeocodingResult(
            success=False,
            error_message="Не удалось определить координаты адреса",
            yandex_unavailable=yandex_failed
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
            
            # Яндекс не возвращает district для house-level адресов в Москве/МО.
            # Используем reverse geocode с kind=district (и locality/settlement для МО в v2).
            if not district and lat and lon and self._yandex_api_key:
                _is_mo = "московская область" in address.lower() or "московская обл" in address.lower()
                district = await self._resolve_district_by_coords(lat, lon, is_mo=_is_mo)

            city, district = normalize_mo_city_and_district(address, city, district)
            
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
        """Геокодирование через OSM (Nominatim) напрямую через geopy"""
        try:
            from geopy.geocoders import Nominatim
            from geopy.exc import GeocoderTimedOut, GeocoderServiceError
            
            geolocator = Nominatim(user_agent="commercial_real_estate_mvp/1.0", timeout=10)
            
            # Геокодируем
            location = await asyncio.to_thread(
                geolocator.geocode,
                address,
                language='ru',
                addressdetails=True
            )
            
            if location is None:
                logger.debug(f"OSM geocoding: no results for '{address}'")
                return GeocodingResult(success=False)
            
            lat, lon = location.latitude, location.longitude
            
            # Извлекаем компоненты адреса
            addr_details = location.raw.get('address', {})
            city = addr_details.get('city') or addr_details.get('town') or addr_details.get('village', '')
            district = addr_details.get('suburb') or addr_details.get('district', '')

            city, district = normalize_mo_city_and_district(address, city, district)

            logger.info(f"OSM geocoding success: {address} → {lat:.6f}, {lon:.6f}")
            
            return GeocodingResult(
                success=True,
                normalized_address=location.address or address,
                latitude=lat,
                longitude=lon,
                city=city,
                district=district,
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
    
    async def _resolve_district_by_coords(
        self, lat: float, lon: float, *, is_mo: bool = False
    ) -> str:
        """
        Определение района по координатам через Yandex reverse geocoding.

        Яндекс не отдаёт district в компонентах для house-level адресов Москвы,
        но при запросе с kind=district возвращает название района.

        При mo_address_normalization_v2=True и is_mo=True дополнительно пробует
        locality/settlement/hamlet — для деревень и посёлков МО.

        Returns:
            Нормализованное название района/населённого пункта или ''
        """
        from core.feature_flags import feature_flags

        kinds_to_try = ["district"]
        if feature_flags.mo_address_normalization_v2 and is_mo:
            kinds_to_try = ["district", "locality", "settlement", "hamlet"]

        for kind in kinds_to_try:
            result = await self._resolve_by_kind(lat, lon, kind)
            if result:
                return result
        return ""

    async def _resolve_by_kind(self, lat: float, lon: float, kind: str) -> str:
        """Один запрос reverse geocode с заданным kind."""
        try:
            import aiohttp

            url = "https://geocode-maps.yandex.ru/1.x/"
            params = {
                'apikey': self._yandex_api_key,
                'geocode': f'{lon},{lat}',
                'format': 'json',
                'results': 1,
                'lang': 'ru_RU',
                'kind': kind,
            }

            timeout = aiohttp.ClientTimeout(total=10)
            async with aiohttp.ClientSession() as session:
                async with session.get(url, params=params, timeout=timeout) as response:
                    if response.status != 200:
                        logger.warning(f"Yandex reverse geocode error: {response.status}")
                        return ""
                    data = await response.json()

            features = data.get('response', {}).get('GeoObjectCollection', {}).get('featureMember', [])
            if not features:
                return ""

            geo_object = features[0]['GeoObject']
            components = geo_object['metaDataProperty']['GeocoderMetaData'].get('Address', {}).get('Components', [])

            # Для district: фильтруем административные округа
            if kind == "district":
                districts = [c['name'] for c in components if c.get('kind') == 'district']
                if not districts:
                    return ""
                precise = [d for d in districts if 'административный округ' not in d.lower()]
                raw = (precise or districts)[-1]
                normalized = normalize_district_name(raw)
                logger.info(f"🏘️ Район по координатам ({lat:.4f}, {lon:.4f}): '{raw}' → '{normalized}'")
                return normalized

            # Для locality/settlement/hamlet: берём name ближайшего объекта
            geo_name = geo_object.get('name', "")
            if geo_name:
                logger.info(
                    f"🏘️ {kind} по координатам ({lat:.4f}, {lon:.4f}): '{geo_name}'"
                )
                return geo_name.lower().strip()
            return ""

        except Exception as e:
            logger.warning(f"Ошибка определения {kind} по координатам: {e}")
            return ""
    
    def parse_structured(self, address: str) -> "ParsedAddress":
        """
        Синхронный структурированный разбор адреса (только regex, без сети).

        Используется v2-ветвью CIAN-парсера (mo_address_normalization_v2=True).
        При флаге=False вызовы проходят, но результат не применяется в CIAN-парсере.
        """
        from core.models import ParsedAddress

        text = (address or "").strip()
        text_lower = text.lower()

        is_moscow = bool(
            "москва" in text_lower
            or "зеленоград" in text_lower
            or re.search(r"\b(?:цао|сао|свао|вао|ювао|юао|юзао|зао|сзао|зелао|нао|тао)\b", text_lower)
        )
        is_mo = not is_moscow and bool(
            "московская область" in text_lower
            or "московская обл" in text_lower
            or "м.о." in text_lower
        )

        city = ""
        district = ""
        locality = ""
        region = ""

        if is_moscow:
            region = "москва"
            city = "москва"
        elif is_mo:
            region = "московская область"
            city = _extract_mo_municipality(text) or ""
            locality = _extract_small_locality(text) or ""
            district = city

        return ParsedAddress(
            raw=text,
            region=region,
            city=city,
            district=district,
            locality=locality,
            is_moscow=is_moscow,
            is_mo=is_mo,
        )

    async def geocode_address_for_distance(self, address: str) -> Optional[Tuple[float, float]]:
        """
        Геокодирование адреса для расчёта расстояния.
        Использует кэш. Возвращает (lat, lon) или None.
        """
        candidates = _build_distance_geocode_candidates(address)
        for candidate in candidates:
            result = await self.geocode(candidate)
            if result.success:
                if candidate != address:
                    logger.info(
                        "📍 Distance geocode fallback сработал: '%s' -> '%s'",
                        address[:80],
                        candidate[:80],
                    )
                return (result.latitude, result.longitude)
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
