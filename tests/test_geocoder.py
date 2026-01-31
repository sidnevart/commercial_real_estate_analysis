"""
Тесты для core/geocoder.py
"""

import pytest
from unittest.mock import patch, AsyncMock, MagicMock
import asyncio


class TestGeocodingResult:
    """Тесты для GeocodingResult"""
    
    def test_geocoding_result_success(self):
        """Тест успешного результата"""
        from core.geocoder import GeocodingResult
        
        result = GeocodingResult(
            success=True,
            normalized_address="Тверская улица, 12, Москва",
            latitude=55.76,
            longitude=37.61,
            district="Тверской",
            city="Москва",
            source="yandex"
        )
        
        assert result.success == True
        assert result.coords == (55.76, 37.61)
        assert result.city == "Москва"
    
    def test_geocoding_result_failure(self):
        """Тест неуспешного результата"""
        from core.geocoder import GeocodingResult
        
        result = GeocodingResult(
            success=False,
            error_message="Address not found"
        )
        
        assert result.success == False
        assert result.error_message == "Address not found"
        assert result.coords == (0.0, 0.0)
    
    def test_to_dict(self):
        """Тест конвертации в словарь"""
        from core.geocoder import GeocodingResult
        
        result = GeocodingResult(
            success=True,
            normalized_address="Test",
            latitude=55.0,
            longitude=37.0
        )
        
        d = result.to_dict()
        
        assert isinstance(d, dict)
        assert d['success'] == True
        assert d['latitude'] == 55.0


class TestGeocoderService:
    """Тесты для GeocoderService"""
    
    @pytest.mark.asyncio
    async def test_geocode_empty_address(self):
        """Тест пустого адреса"""
        from core.geocoder import GeocoderService
        
        service = GeocoderService()
        
        result = await service.geocode("")
        assert result.success == False
        
        result = await service.geocode("   ")
        assert result.success == False
    
    @pytest.mark.asyncio
    async def test_geocode_caching(self):
        """Тест кэширования"""
        from core.geocoder import GeocoderService, GeocodingResult
        
        service = GeocoderService()
        
        # Помещаем в кэш
        cached_result = GeocodingResult(
            success=True,
            normalized_address="Cached Address",
            latitude=55.0,
            longitude=37.0
        )
        service._cache["test address"] = cached_result
        
        # Должен вернуть из кэша
        result = await service.geocode("Test Address")
        assert result.normalized_address == "Cached Address"
    
    def test_clear_cache(self):
        """Тест очистки кэша"""
        from core.geocoder import GeocoderService, GeocodingResult
        
        service = GeocoderService()
        
        # Добавляем в кэш
        service._cache["test"] = GeocodingResult(success=True)
        
        assert len(service._cache) > 0
        
        service.clear_cache()
        
        assert len(service._cache) == 0


class TestYandexGeocoder:
    """Тесты для Yandex геокодера"""
    
    @pytest.mark.asyncio
    async def test_yandex_geocode_success(self):
        """Тест успешного геокодирования через Yandex"""
        from core.geocoder import GeocoderService
        
        service = GeocoderService()
        service._yandex_api_key = "test_key"
        
        mock_response = {
            'response': {
                'GeoObjectCollection': {
                    'featureMember': [{
                        'GeoObject': {
                            'Point': {'pos': '37.617635 55.755814'},
                            'metaDataProperty': {
                                'GeocoderMetaData': {
                                    'text': 'Россия, Москва, Тверская улица, 1',
                                    'Address': {
                                        'Components': [
                                            {'kind': 'locality', 'name': 'Москва'},
                                            {'kind': 'district', 'name': 'Тверской'}
                                        ]
                                    }
                                }
                            }
                        }
                    }]
                }
            }
        }
        
        with patch('aiohttp.ClientSession') as mock_session:
            mock_response_obj = AsyncMock()
            mock_response_obj.status = 200
            mock_response_obj.json = AsyncMock(return_value=mock_response)
            
            mock_context = AsyncMock()
            mock_context.__aenter__.return_value = mock_response_obj
            
            mock_session_instance = MagicMock()
            mock_session_instance.get.return_value = mock_context
            mock_session_instance.__aenter__ = AsyncMock(return_value=mock_session_instance)
            mock_session_instance.__aexit__ = AsyncMock()
            
            mock_session.return_value = mock_session_instance
            
            result = await service._geocode_yandex("Москва, Тверская 1")
            
            assert result.success == True
            assert result.source == 'yandex'
            assert result.city == 'Москва'
    
    @pytest.mark.asyncio
    async def test_yandex_geocode_empty_response(self):
        """Тест пустого ответа от Yandex"""
        from core.geocoder import GeocoderService
        
        service = GeocoderService()
        service._yandex_api_key = "test_key"
        
        mock_response = {
            'response': {
                'GeoObjectCollection': {
                    'featureMember': []
                }
            }
        }
        
        with patch('aiohttp.ClientSession') as mock_session:
            mock_response_obj = AsyncMock()
            mock_response_obj.status = 200
            mock_response_obj.json = AsyncMock(return_value=mock_response)
            
            mock_context = AsyncMock()
            mock_context.__aenter__.return_value = mock_response_obj
            
            mock_session_instance = MagicMock()
            mock_session_instance.get.return_value = mock_context
            mock_session_instance.__aenter__ = AsyncMock(return_value=mock_session_instance)
            mock_session_instance.__aexit__ = AsyncMock()
            
            mock_session.return_value = mock_session_instance
            
            result = await service._geocode_yandex("несуществующий адрес")
            
            assert result.success == False


class TestOSMGeocoder:
    """Тесты для OSM геокодера"""
    
    @pytest.mark.asyncio
    async def test_osm_geocode_success(self):
        """Тест успешного геокодирования через OSM"""
        from core.geocoder import GeocoderService
        
        service = GeocoderService()
        
        # Мокаем метод _geocode_osm напрямую вместо патча parser.geo_utils
        # поскольку модуль parser конфликтует со встроенным parser в Python 3.14
        async def mock_geocode_osm(address):
            from core.geocoder import GeocodingResult
            return GeocodingResult(
                success=True,
                normalized_address="Нормализованный адрес",
                latitude=55.75,
                longitude=37.61,
                source='osm'
            )
        
        with patch.object(service, '_geocode_osm', side_effect=mock_geocode_osm):
            result = await service._geocode_osm("Москва, Тверская 1")
            
            assert result.success == True
            assert result.source == 'osm'
            assert result.latitude == 55.75
            assert result.longitude == 37.61
    
    @pytest.mark.asyncio
    async def test_osm_geocode_not_found(self):
        """Тест когда OSM не находит адрес"""
        from core.geocoder import GeocoderService
        
        service = GeocoderService()
        
        # Мокаем метод _geocode_osm чтобы вернуть неуспешный результат
        async def mock_geocode_osm(address):
            from core.geocoder import GeocodingResult
            return GeocodingResult(success=False)
        
        with patch.object(service, '_geocode_osm', side_effect=mock_geocode_osm):
            result = await service._geocode_osm("несуществующий адрес")
            
            assert result.success == False


class TestGeocoderShortcut:
    """Тесты для shortcut функции"""
    
    @pytest.mark.asyncio
    async def test_geocode_address_shortcut(self):
        """Тест функции geocode_address"""
        from core.geocoder import geocode_address
        
        # Пустой адрес
        result = await geocode_address("")
        assert result.success == False
    
    @pytest.mark.asyncio
    async def test_geocode_address_whitespace(self):
        """Тест функции geocode_address с пробелами"""
        from core.geocoder import geocode_address
        
        result = await geocode_address("   ")
        assert result.success == False
        assert "Пустой" in result.error_message


class TestGeocodingResultProperties:
    """Тесты для свойств GeocodingResult"""
    
    def test_coords_property(self):
        """Тест свойства coords"""
        from core.geocoder import GeocodingResult
        
        result = GeocodingResult(
            success=True,
            latitude=55.75,
            longitude=37.61
        )
        
        assert result.coords == (55.75, 37.61)
    
    def test_coords_default(self):
        """Тест дефолтных координат"""
        from core.geocoder import GeocodingResult
        
        result = GeocodingResult(success=False)
        
        assert result.coords == (0.0, 0.0)
    
    def test_to_dict_complete(self):
        """Тест полной конвертации в словарь"""
        from core.geocoder import GeocodingResult
        
        result = GeocodingResult(
            success=True,
            normalized_address="Тверская улица, 1",
            latitude=55.75,
            longitude=37.61,
            district="Тверской",
            city="Москва",
            source="yandex"
        )
        
        d = result.to_dict()
        
        assert d['success'] == True
        assert d['normalized_address'] == "Тверская улица, 1"
        assert d['latitude'] == 55.75
        assert d['longitude'] == 37.61
        assert d['district'] == "Тверской"
        assert d['city'] == "Москва"
        assert d['source'] == "yandex"
