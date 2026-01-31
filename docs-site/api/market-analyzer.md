# MarketAnalyzer API

API для анализа рынка коммерческой недвижимости.

## Обзор

`core/market_analyzer.py` анализирует рынок и находит аналоги объектов.

## Использование

```python
from core.market_analyzer import MarketAnalyzer

analyzer = MarketAnalyzer()

result = await analyzer.analyze(
    address="Москва, Тверская 12",
    latitude=55.7633,
    longitude=37.6094,
    segment="office",
    area=150.0,
    deal_type="rent"
)

if result.success:
    print(f"Медиана: {result.median_price_per_sqm:,.0f} ₽/м²")
    print(f"Найдено аналогов: {len(result.analogs)}")
```

## API

### MarketAnalysisResult

```python
@dataclass
class MarketAnalysisResult:
    """Результат анализа рынка"""
    success: bool
    analogs: List[Offer]              # Найденные аналоги
    median_price_per_sqm: float       # Медианная цена за м²
    min_price_per_sqm: float          # Минимальная цена
    max_price_per_sqm: float          # Максимальная цена
    average_price_per_sqm: float      # Средняя цена
    address: str                      # Анализируемый адрес
    segment: str                      # Сегмент
    area: float                       # Площадь
    deal_type: str                    # Тип сделки
    gap_yearly: float = 0.0           # Годовой ГЭП (для аренды)
    error_message: str = ""           # Сообщение об ошибке
```

### MarketAnalyzer

```python
class MarketAnalyzer:
    """Анализатор рынка"""
    
    def __init__(self):
        self.search_radius = CONFIG.get('area_search_radius', 2.0)
        self.area_tolerance = 0.3  # ±30%
    
    async def analyze(
        self,
        address: str,
        latitude: float,
        longitude: float,
        segment: str,
        area: float,
        deal_type: str,
        search_radius: Optional[float] = None
    ) -> MarketAnalysisResult:
        """
        Анализ рынка по параметрам.
        
        Args:
            address: Адрес объекта
            latitude: Широта
            longitude: Долгота
            segment: Сегмент (office, retail, psn)
            area: Площадь в м²
            deal_type: Тип сделки (sale, rent)
            search_radius: Радиус поиска (км), default из конфига
            
        Returns:
            MarketAnalysisResult с аналогами и метриками
        """
```

## Алгоритм анализа

```mermaid
flowchart TD
    A[Входные параметры] --> B[Загрузка данных из Google Sheets]
    B --> C[Фильтрация по сегменту]
    C --> D[Фильтрация по типу сделки]
    D --> E[Фильтрация по радиусу]
    E --> F[Фильтрация по площади ±30%]
    F --> G{Есть аналоги?}
    G -->|Да| H[Расчёт метрик]
    G -->|Нет| I[Ошибка: нет аналогов]
    H --> J[MarketAnalysisResult]
```

## Фильтрация аналогов

### По радиусу

```python
def _filter_by_radius(
    self,
    offers: List[Offer],
    lat: float,
    lon: float,
    radius_km: float
) -> List[Offer]:
    """Фильтрация по расстоянию"""
    filtered = []
    for offer in offers:
        distance = self._calculate_distance(
            lat, lon,
            offer.latitude, offer.longitude
        )
        if distance <= radius_km:
            offer.distance_to_lot = distance
            filtered.append(offer)
    return filtered
```

### По площади

```python
def _filter_by_area(
    self,
    offers: List[Offer],
    target_area: float,
    tolerance: float = 0.3
) -> List[Offer]:
    """Фильтрация по площади ±30%"""
    min_area = target_area * (1 - tolerance)
    max_area = target_area * (1 + tolerance)
    return [o for o in offers if min_area <= o.area <= max_area]
```

## Расчёт метрик

### Медиана

```python
import statistics

def _calculate_metrics(self, offers: List[Offer]) -> dict:
    prices = [o.price_per_sqm for o in offers]
    
    return {
        'median': statistics.median(prices),
        'min': min(prices),
        'max': max(prices),
        'average': statistics.mean(prices),
    }
```

### Годовой ГЭП (для аренды)

$$\text{GAP} = \text{median\_price} \times \text{area} \times 12$$

```python
def _calculate_gap(self, median_price: float, area: float) -> float:
    """Годовой ГЭП для аренды"""
    return median_price * area * 12
```

## Параметры конфигурации

| Параметр | Описание | Default |
|----------|----------|---------|
| `area_search_radius` | Радиус поиска (км) | 2.0 |
| `area_tolerance` | Допуск по площади | 0.3 (±30%) |

## Сегменты

| Сегмент | Код | Описание |
|---------|-----|----------|
| Офис | `office` | Офисные помещения |
| Street Retail | `retail` | Торговые помещения |
| ПСН | `psn` | Помещения свободного назначения |
| Склад | `warehouse` | Складские помещения |

## Типы сделок

| Тип | Код | Метрика цены |
|-----|-----|--------------|
| Продажа | `sale` | ₽/м² |
| Аренда | `rent` | ₽/м²/месяц или ₽/м²/год |

## Примеры

### Анализ офиса в аренду

```python
result = await analyzer.analyze(
    address="Москва, Тверская 12",
    latitude=55.7633,
    longitude=37.6094,
    segment="office",
    area=150.0,
    deal_type="rent"
)

print(f"""
📊 Результаты анализа

📍 Адрес: {result.address}
🏢 Сегмент: {result.segment}
📐 Площадь: {result.area} м²

📈 Медианная ставка: {result.median_price_per_sqm:,.0f} ₽/м²/год
📉 Диапазон: {result.min_price_per_sqm:,.0f} - {result.max_price_per_sqm:,.0f}
💰 Годовой ГЭП: {result.gap_yearly:,.0f} ₽

🔍 Найдено аналогов: {len(result.analogs)}
""")
```

### Анализ ритейла на продажу

```python
result = await analyzer.analyze(
    address="Москва, Арбат 15",
    latitude=55.7517,
    longitude=37.5915,
    segment="retail",
    area=80.0,
    deal_type="sale"
)
```

## Обработка ошибок

```python
result = await analyzer.analyze(...)

if not result.success:
    if "Нет аналогов" in result.error_message:
        # Расширить радиус или изменить параметры
        pass
    else:
        # Другая ошибка
        logger.error(result.error_message)
```

## Тесты

```bash
./ci-venv/bin/python3 -m pytest tests/test_market_analyzer.py -v
```

```python
@pytest.mark.asyncio
async def test_analyze_with_analogs(mock_google_sheets):
    analyzer = MarketAnalyzer()
    
    result = await analyzer.analyze(
        address="Москва, Тверская 12",
        latitude=55.7633,
        longitude=37.6094,
        segment="office",
        area=150.0,
        deal_type="sale"
    )
    
    assert result.success
    assert len(result.analogs) > 0
    assert result.median_price_per_sqm > 0

@pytest.mark.asyncio
async def test_analyze_no_analogs():
    analyzer = MarketAnalyzer()
    
    # Очень маленький радиус - не найдёт аналогов
    result = await analyzer.analyze(
        address="Test",
        latitude=0.0,
        longitude=0.0,
        segment="office",
        area=150.0,
        deal_type="sale",
        search_radius=0.001
    )
    
    assert not result.success
    assert "аналог" in result.error_message.lower()
```
