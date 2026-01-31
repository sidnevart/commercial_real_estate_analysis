# Unit тесты

Руководство по unit тестам проекта.

## Обзор

Unit тесты проверяют отдельные модули без внешних зависимостей.

## Структура

```
tests/
├── test_lot_evaluator.py      # LotEvaluator
├── test_market_analyzer.py    # MarketAnalyzer
├── test_feature_flags.py      # FeatureFlags
├── test_geocoder.py           # GeocoderService
├── test_healthcheck.py        # Healthcheck
└── test_config.py             # Config (если есть)
```

## Запуск

```bash
# Все unit тесты
./ci-venv/bin/python3 -m pytest tests/test_*.py \
    --ignore=tests/test_handlers_*.py \
    --ignore=tests/e2e \
    -v

# Конкретный модуль
./ci-venv/bin/python3 -m pytest tests/test_lot_evaluator.py -v

# Конкретный тест
./ci-venv/bin/python3 -m pytest tests/test_lot_evaluator.py::test_evaluate_profitable -v
```

## test_lot_evaluator.py

### Что тестируем

- Расчёт отклонения от рынка
- Расчёт доходности
- Расчёт окупаемости
- Проверка KPI
- Генерация вердиктов

### Примеры тестов

```python
import pytest
from core.lot_evaluator import LotEvaluator, KPIParams

@pytest.fixture
def evaluator():
    return LotEvaluator()

@pytest.fixture
def mock_market_result():
    """Мок результата анализа рынка"""
    return MarketAnalysisResult(
        success=True,
        analogs=[...],
        median_price_per_sqm=250000,
        min_price_per_sqm=200000,
        max_price_per_sqm=300000,
    )

def test_calculate_deviation_below_market(evaluator):
    """Цена ниже рынка → отрицательное отклонение"""
    lot_price = 200000  # ₽/м²
    market_price = 250000  # ₽/м²
    
    deviation = evaluator._calculate_deviation(lot_price, market_price)
    
    assert deviation == -20.0  # -20%

def test_calculate_deviation_above_market(evaluator):
    """Цена выше рынка → положительное отклонение"""
    lot_price = 300000
    market_price = 250000
    
    deviation = evaluator._calculate_deviation(lot_price, market_price)
    
    assert deviation == 20.0  # +20%

def test_check_kpi_all_pass(evaluator):
    """Все KPI пройдены"""
    kpi_params = KPIParams(
        min_yield=10.0,
        max_payback_years=10.0,
        min_profitability=15.0
    )
    
    result = evaluator._check_kpi(
        yield_pct=15.0,
        payback_years=7.0,
        profitability=25.0,
        kpi_params=kpi_params
    )
    
    assert result['yield'] is True
    assert result['payback'] is True
    assert result['profitability'] is True

def test_check_kpi_partial_fail(evaluator):
    """Часть KPI не пройдена"""
    kpi_params = KPIParams()
    
    result = evaluator._check_kpi(
        yield_pct=8.0,   # < 10% ❌
        payback_years=12.0,  # > 10 ❌
        profitability=20.0,  # > 15% ✅
        kpi_params=kpi_params
    )
    
    assert result['yield'] is False
    assert result['payback'] is False
    assert result['profitability'] is True

def test_verdict_profitable(evaluator):
    """Вердикт ВЫГОДНО"""
    kpi_results = {'yield': True, 'payback': True, 'profitability': True}
    
    verdict = evaluator._determine_verdict(kpi_results, deviation=-15.0)
    
    assert verdict == "ВЫГОДНО"

def test_verdict_not_profitable(evaluator):
    """Вердикт НЕ ВЫГОДНО"""
    kpi_results = {'yield': False, 'payback': False, 'profitability': False}
    
    verdict = evaluator._determine_verdict(kpi_results, deviation=30.0)
    
    assert verdict == "НЕ ВЫГОДНО"
```

## test_market_analyzer.py

### Что тестируем

- Фильтрация по радиусу
- Фильтрация по площади
- Расчёт медианы
- Обработка пустых результатов

### Примеры тестов

```python
import pytest
from core.market_analyzer import MarketAnalyzer

@pytest.fixture
def analyzer():
    return MarketAnalyzer()

@pytest.fixture
def sample_offers():
    """Тестовые предложения"""
    return [
        Offer(id="1", price_per_sqm=250000, area=100, latitude=55.76, longitude=37.60),
        Offer(id="2", price_per_sqm=280000, area=120, latitude=55.77, longitude=37.61),
        Offer(id="3", price_per_sqm=300000, area=150, latitude=55.75, longitude=37.59),
    ]

def test_filter_by_radius(analyzer, sample_offers):
    """Фильтрация по расстоянию"""
    center_lat, center_lon = 55.76, 37.60
    
    filtered = analyzer._filter_by_radius(
        sample_offers,
        center_lat, center_lon,
        radius_km=1.0
    )
    
    assert len(filtered) <= len(sample_offers)
    for offer in filtered:
        assert offer.distance_to_lot <= 1.0

def test_filter_by_area(analyzer, sample_offers):
    """Фильтрация по площади ±30%"""
    filtered = analyzer._filter_by_area(
        sample_offers,
        target_area=100.0,
        tolerance=0.3
    )
    
    # 100 ± 30% = [70, 130]
    for offer in filtered:
        assert 70 <= offer.area <= 130

def test_calculate_median(analyzer):
    """Расчёт медианы"""
    prices = [200000, 250000, 300000, 280000, 220000]
    
    median = analyzer._calculate_median(prices)
    
    assert median == 250000  # Средний элемент

def test_analyze_no_analogs(analyzer):
    """Нет аналогов в радиусе"""
    result = analyzer._build_result(
        analogs=[],
        address="Test",
        segment="office",
        area=100,
        deal_type="sale"
    )
    
    assert not result.success
    assert "аналог" in result.error_message.lower()
```

## test_feature_flags.py

```python
import os
import pytest
from core.feature_flags import FeatureFlags

@pytest.fixture
def clean_env():
    """Очищаем ENV перед тестом"""
    keys = ['PARSER_ENABLED', 'GPT_ENABLED', 'TEST_MODE', 'PRIVATE_CHAT_MODE']
    original = {k: os.environ.get(k) for k in keys}
    
    for k in keys:
        os.environ.pop(k, None)
    
    yield
    
    for k, v in original.items():
        if v is not None:
            os.environ[k] = v
        else:
            os.environ.pop(k, None)

def test_default_values(clean_env):
    """Значения по умолчанию"""
    flags = FeatureFlags()
    
    assert flags.parser_enabled is True
    assert flags.gpt_enabled is True
    assert flags.test_mode is False
    assert flags.private_chat_mode is False

def test_env_override(clean_env):
    """ENV переопределяет default"""
    os.environ['PARSER_ENABLED'] = 'false'
    os.environ['TEST_MODE'] = 'true'
    
    flags = FeatureFlags()
    
    assert flags.parser_enabled is False
    assert flags.test_mode is True

def test_truthy_values(clean_env):
    """Различные truthy значения"""
    for val in ['true', 'True', 'TRUE', '1', 'yes', 'on']:
        os.environ['TEST_FLAG'] = val
        flags = FeatureFlags()
        assert flags._get_flag('TEST_FLAG', False) is True

def test_falsy_values(clean_env):
    """Различные falsy значения"""
    for val in ['false', 'False', 'FALSE', '0', 'no', 'off']:
        os.environ['TEST_FLAG'] = val
        flags = FeatureFlags()
        assert flags._get_flag('TEST_FLAG', True) is False
```

## test_geocoder.py

```python
import pytest
from unittest.mock import AsyncMock, patch
from core.geocoder import GeocoderService, geocode_address

@pytest.fixture
def geocoder():
    return GeocoderService()

@pytest.mark.asyncio
async def test_geocode_empty_address(geocoder):
    """Пустой адрес"""
    result = await geocoder.geocode("")
    
    assert not result.success
    assert "Пустой" in result.error_message

@pytest.mark.asyncio
async def test_geocode_cache(geocoder):
    """Кэширование результатов"""
    with patch.object(geocoder, '_geocode_yandex') as mock:
        mock.return_value = GeocodingResult(
            success=True,
            normalized_address="Test",
            latitude=55.0,
            longitude=37.0
        )
        
        # Первый запрос
        result1 = await geocoder.geocode("test address")
        # Второй запрос (из кэша)
        result2 = await geocoder.geocode("test address")
        
        # API вызван только 1 раз
        assert mock.call_count == 1
        assert result1.latitude == result2.latitude

@pytest.mark.asyncio
async def test_clear_cache(geocoder):
    """Очистка кэша"""
    geocoder._cache['test'] = GeocodingResult(success=True)
    
    geocoder.clear_cache()
    
    assert len(geocoder._cache) == 0
```

## Моки и фикстуры

### Мок Google Sheets

```python
@pytest.fixture
def mock_google_sheets(monkeypatch):
    """Мок Google Sheets API"""
    mock_offers = [
        Offer(id="1", price_per_sqm=250000, ...),
        Offer(id="2", price_per_sqm=280000, ...),
    ]
    
    async def mock_get_offers(*args, **kwargs):
        return mock_offers
    
    monkeypatch.setattr(
        'parser.google_sheets.GoogleSheetsClient.get_offers',
        mock_get_offers
    )
    
    return mock_offers
```

### Мок Yandex Geocoder

```python
@pytest.fixture
def mock_yandex_geocoder(monkeypatch):
    """Мок Yandex Geocoder API"""
    async def mock_geocode(address):
        return GeocodingResult(
            success=True,
            normalized_address=f"Нормализованный: {address}",
            latitude=55.7558,
            longitude=37.6173,
            district="Центральный"
        )
    
    monkeypatch.setattr(
        'core.geocoder.GeocoderService._geocode_yandex',
        mock_geocode
    )
```

## Best Practices

1. **Изоляция** — тесты не должны зависеть друг от друга
2. **Моки** — изолируйте внешние зависимости
3. **AAA** — Arrange, Act, Assert
4. **Descriptive names** — `test_<что>_<условие>_<ожидание>`
5. **Fixtures** — переиспользуйте общий setup
