"""
Тесты для core/geocoder.py
"""

import pytest
from unittest.mock import patch, MagicMock, AsyncMock


class TestGeocodingResult:
    """Тесты для GeocodingResult"""
    
    def test_default_values(self):
        """Тест дефолтных значений"""
        from core.geocoder import GeocodingResult
        
        result = GeocodingResult(success=True)
        
        assert result.success is True
        assert result.normalized_address == ""
        assert result.latitude == 0.0
        assert result.longitude == 0.0
    
    def test_full_result(self):
        """Тест полного результата"""
        from core.geocoder import GeocodingResult
        
        result = GeocodingResult(
            success=True,
            normalized_address="Москва, Тверская 1",
            latitude=55.7558,
            longitude=37.6173,
            district="ЦАО",
            city="Москва",
            source="yandex"
        )
        
        assert result.success is True
        assert result.latitude == 55.7558
        assert result.district == "ЦАО"
        assert result.source == "yandex"
    
    def test_coords_property(self):
        """Тест свойства coords"""
        from core.geocoder import GeocodingResult
        
        result = GeocodingResult(
            success=True,
            latitude=55.7558,
            longitude=37.6173
        )
        
        assert result.coords == (55.7558, 37.6173)
    
    def test_to_dict(self):
        """Тест сериализации в словарь"""
        from core.geocoder import GeocodingResult
        
        result = GeocodingResult(
            success=True,
            normalized_address="Москва",
            latitude=55.7558,
            longitude=37.6173,
            district="ЦАО",
            city="Москва",
            source="nominatim"
        )
        
        d = result.to_dict()
        
        assert isinstance(d, dict)
        assert d['success'] is True
        assert d['latitude'] == 55.7558
        assert d['source'] == "nominatim"


class TestGeocoderServiceInit:
    """Тесты инициализации GeocoderService"""
    
    def test_service_creation(self):
        """Тест создания сервиса"""
        from core.geocoder import GeocoderService
        
        service = GeocoderService()
        
        assert service._cache == {}
    
    def test_service_has_cache(self):
        """Тест что сервис имеет кэш"""
        from core.geocoder import GeocoderService
        
        service = GeocoderService()
        
        assert hasattr(service, '_cache')
        assert isinstance(service._cache, dict)


class TestMoNormalization:
    def test_normalize_mo_city_and_district_uses_municipality_for_small_locality(self):
        from core.geocoder import normalize_mo_city_and_district

        city, district = normalize_mo_city_and_district(
            "Россия, Московская область, городской округ Балашиха, деревня Пуршево",
            "деревня Пуршево",
            "",
        )

        assert city == "Балашиха"
        assert district == "деревня Пуршево"


class TestGeocoderServiceGeocode:
    """Тесты метода geocode"""
    
    @pytest.mark.asyncio
    async def test_geocode_empty_address(self):
        """Тест геокодирования пустого адреса"""
        from core.geocoder import GeocoderService
        
        service = GeocoderService()
        
        result = await service.geocode("")
        
        assert result.success is False
        assert "Пустой адрес" in result.error_message
    
    @pytest.mark.asyncio
    async def test_geocode_whitespace_address(self):
        """Тест геокодирования адреса из пробелов"""
        from core.geocoder import GeocoderService
        
        service = GeocoderService()
        
        result = await service.geocode("   ")
        
        assert result.success is False
    
    @pytest.mark.asyncio
    async def test_geocode_cache_hit(self):
        """Тест попадания в кэш"""
        from core.geocoder import GeocoderService, GeocodingResult
        
        service = GeocoderService()
        
        # Заполняем кэш напрямую
        cached_result = GeocodingResult(
            success=True,
            normalized_address="Москва, Тверская 1",
            latitude=55.7558,
            longitude=37.6173,
            source="cache"
        )
        service._cache["москва, тверская 1"] = cached_result
        
        # Получаем из кэша
        result = await service.geocode("Москва, Тверская 1")
        
        assert result.success is True
        assert result.latitude == 55.7558
        assert result.source == "cache"
    
    @pytest.mark.asyncio
    async def test_geocode_cache_case_insensitive(self):
        """Тест что кэш регистронезависимый"""
        from core.geocoder import GeocoderService, GeocodingResult
        
        service = GeocoderService()
        
        # Заполняем кэш с lowercase ключом
        cached_result = GeocodingResult(
            success=True,
            normalized_address="Москва",
            latitude=55.75,
            longitude=37.62
        )
        service._cache["москва"] = cached_result
        
        # Ищем с разным регистром
        result = await service.geocode("МОСКВА")
        
        assert result.success is True
        assert result.latitude == 55.75


class TestGeocoderYandex:
    """Тесты Yandex геокодера"""
    
    @pytest.mark.asyncio
    async def test_yandex_geocoder_no_api_key(self):
        """Тест без API ключа - должен пропустить Yandex"""
        from core.geocoder import GeocoderService, GeocodingResult
        
        service = GeocoderService()
        service._yandex_api_key = None
        
        # Мокаем OSM fallback
        with patch.object(
            service, '_geocode_osm', 
            new_callable=AsyncMock,
            return_value=GeocodingResult(success=False, error_message="Not found")
        ):
            result = await service.geocode("Test Address")
        
        # Без Yandex ключа и с неудачным OSM - ошибка
        assert result.success is False


class TestGeocoderOSM:
    """Тесты OSM геокодера"""
    
    @pytest.mark.asyncio
    async def test_osm_fallback(self):
        """Тест fallback на OSM"""
        from core.geocoder import GeocoderService, GeocodingResult
        
        service = GeocoderService()
        service._yandex_api_key = None  # Нет Yandex
        
        # Мокаем успешный OSM
        osm_result = GeocodingResult(
            success=True,
            normalized_address="Moscow, Russia",
            latitude=55.75,
            longitude=37.62,
            source="nominatim"
        )
        
        with patch.object(
            service, '_geocode_osm',
            new_callable=AsyncMock,
            return_value=osm_result
        ):
            result = await service.geocode("Москва")
        
        assert result.success is True
        assert result.source == "nominatim"


class TestGeocoderCaching:
    """Тесты кэширования"""
    
    @pytest.mark.asyncio
    async def test_successful_result_cached(self):
        """Тест что успешный результат кэшируется"""
        from core.geocoder import GeocoderService, GeocodingResult
        
        service = GeocoderService()
        service._yandex_api_key = None
        
        osm_result = GeocodingResult(
            success=True,
            normalized_address="Test",
            latitude=55.0,
            longitude=37.0,
            source="osm"
        )
        
        with patch.object(
            service, '_geocode_osm',
            new_callable=AsyncMock,
            return_value=osm_result
        ):
            await service.geocode("Test Address")
        
        # Проверяем что результат в кэше
        assert "test address" in service._cache
        assert service._cache["test address"].success is True


class TestGeocoderEdgeCases:
    """Тесты граничных случаев"""
    
    def test_geocoding_result_error(self):
        """Тест создания ошибочного результата"""
        from core.geocoder import GeocodingResult
        
        result = GeocodingResult(
            success=False,
            error_message="API Error"
        )
        
        assert result.success is False
        assert result.error_message == "API Error"
        assert result.coords == (0.0, 0.0)
    
    def test_geocoding_result_with_district(self):
        """Тест результата с районом"""
        from core.geocoder import GeocodingResult
        
        result = GeocodingResult(
            success=True,
            normalized_address="Москва, ЦАО, Тверская улица",
            latitude=55.76,
            longitude=37.59,
            district="Тверской",
            city="Москва"
        )
        
        assert result.district == "Тверской"
        assert result.city == "Москва"


class TestDistanceGeocodingFallback:
    @pytest.mark.asyncio
    async def test_geocode_address_for_distance_retries_simplified_candidates(self):
        from core.geocoder import GeocoderService, GeocodingResult

        service = GeocoderService()
        calls = []

        async def _fake_geocode(address: str):
            calls.append(address)
            if address == "Одинцовский, поселок Часцы":
                return GeocodingResult(
                    success=True,
                    latitude=55.0,
                    longitude=37.0,
                    source="osm",
                )
            return GeocodingResult(success=False)

        with patch.object(service, "geocode", new=AsyncMock(side_effect=_fake_geocode)):
            coords = await service.geocode_address_for_distance(
                "Россия, Московская область, Одинцовский городской округ, пос. Часцы, Можайское шоссе, 131Бк5"
            )

        assert coords == (55.0, 37.0)
        assert calls[0] == "Россия, Московская область, Одинцовский городской округ, поселок Часцы, Можайское шоссе, 131Бк5"
        assert "Одинцовский, поселок Часцы" in calls
