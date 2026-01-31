# LotEvaluator API

API для оценки инвестиционной привлекательности лотов.

## Обзор

`core/lot_evaluator.py` оценивает лоты по KPI и выдаёт рекомендации.

## Использование

```python
from core.lot_evaluator import LotEvaluator, KPIParams

evaluator = LotEvaluator()

result = await evaluator.evaluate(
    address="Москва, Ленинский 45",
    latitude=55.7000,
    longitude=37.5800,
    segment="office",
    area=200.0,
    price=40_000_000,
    deal_type="sale",
    kpi_params=KPIParams()  # Стандартные KPI
)

print(f"Вердикт: {result.verdict}")
print(f"Отклонение от рынка: {result.market_deviation:.1f}%")
```

## API

### KPIParams

```python
@dataclass
class KPIParams:
    """Параметры KPI для оценки"""
    min_yield: float = 10.0           # Мин. доходность (%)
    max_payback_years: float = 10.0   # Макс. срок окупаемости (лет)
    min_profitability: float = 15.0   # Мин. рентабельность (%)
```

### LotEvaluationResult

```python
@dataclass
class LotEvaluationResult:
    """Результат оценки лота"""
    success: bool
    verdict: str                      # "ВЫГОДНО" / "НЕ ВЫГОДНО" / "ТРЕБУЕТ АНАЛИЗА"
    lot_price: float                  # Цена лота
    lot_price_per_sqm: float          # Цена за м²
    market_median_price: float        # Медианная цена рынка
    market_deviation: float           # Отклонение от рынка (%)
    estimated_yield: float            # Расчётная доходность (%)
    payback_years: float              # Срок окупаемости (лет)
    profitability: float              # Рентабельность (%)
    kpi_results: Dict[str, bool]      # Результаты по каждому KPI
    recommendation: str               # Текстовая рекомендация
    analogs_count: int                # Количество аналогов
    market_result: MarketAnalysisResult  # Результат анализа рынка
    error_message: str = ""
```

### LotEvaluator

```python
class LotEvaluator:
    """Оценщик инвестиционных лотов"""
    
    def __init__(self):
        self.market_analyzer = MarketAnalyzer()
    
    async def evaluate(
        self,
        address: str,
        latitude: float,
        longitude: float,
        segment: str,
        area: float,
        price: float,
        deal_type: str,
        kpi_params: Optional[KPIParams] = None
    ) -> LotEvaluationResult:
        """
        Оценка лота по KPI.
        
        Args:
            address: Адрес объекта
            latitude: Широта
            longitude: Долгота
            segment: Сегмент
            area: Площадь (м²)
            price: Цена лота (₽)
            deal_type: Тип сделки
            kpi_params: Параметры KPI (default из ТЗ)
            
        Returns:
            LotEvaluationResult с вердиктом и рекомендациями
        """
```

## Алгоритм оценки

```mermaid
flowchart TD
    A[Лот: адрес, площадь, цена] --> B[MarketAnalyzer.analyze]
    B --> C{Аналоги найдены?}
    C -->|Нет| D[Вердикт: ТРЕБУЕТ АНАЛИЗА]
    C -->|Да| E[Расчёт price_per_sqm]
    E --> F[Расчёт отклонения от рынка]
    F --> G{Тип сделки?}
    G -->|Sale| H[Расчёт рентабельности]
    G -->|Rent| I[Расчёт доходности и окупаемости]
    H --> J[Проверка KPI]
    I --> J
    J --> K{Все KPI пройдены?}
    K -->|Да| L[✅ ВЫГОДНО]
    K -->|Частично| M[⚠️ ТРЕБУЕТ АНАЛИЗА]
    K -->|Нет| N[❌ НЕ ВЫГОДНО]
    L --> O[Формирование рекомендации]
    M --> O
    N --> O
```

## Формулы

### Отклонение от рынка

$$\text{deviation} = \frac{\text{lot\_price\_per\_sqm} - \text{market\_median}}{\text{market\_median}} \times 100\%$$

**Интерпретация:**
- `-20%` — лот на 20% дешевле рынка ✅
- `+15%` — лот на 15% дороже рынка ❌

### Доходность (для аренды)

$$\text{yield} = \frac{\text{annual\_rent\_income}}{\text{lot\_price}} \times 100\%$$

где `annual_rent_income = market_rent_price × area × 12`

### Срок окупаемости

$$\text{payback} = \frac{\text{lot\_price}}{\text{annual\_rent\_income}}$$

### Рентабельность (для продажи)

$$\text{profitability} = \frac{\text{market\_price} - \text{lot\_price}}{\text{lot\_price}} \times 100\%$$

## KPI из ТЗ

| KPI | Условие | Порог |
|-----|---------|-------|
| Доходность | `yield >= min_yield` | 10% |
| Окупаемость | `payback <= max_payback_years` | 10 лет |
| Рентабельность | `profitability >= min_profitability` | 15% |

## Вердикты

| Вердикт | Условие | Emoji |
|---------|---------|-------|
| ВЫГОДНО | Все KPI пройдены | ✅ |
| НЕ ВЫГОДНО | Критические KPI не пройдены | ❌ |
| ТРЕБУЕТ АНАЛИЗА | Частично пройдены / мало аналогов | ⚠️ |

## Примеры

### Выгодный лот

```python
# Офис за 40 млн при рыночной цене 50 млн
result = await evaluator.evaluate(
    address="Москва, Ленинский 45",
    latitude=55.70,
    longitude=37.58,
    segment="office",
    area=200.0,
    price=40_000_000,  # 200,000 ₽/м²
    deal_type="sale",
    kpi_params=KPIParams()
)

# Рынок: 250,000 ₽/м²
# Отклонение: -20% ✅
# Рентабельность: 25% ✅ (>15%)
# Вердикт: ВЫГОДНО
```

### Невыгодный лот

```python
# Офис за 60 млн при рыночной цене 45 млн
result = await evaluator.evaluate(
    address="Москва, Тверская 5",
    latitude=55.76,
    longitude=37.60,
    segment="office",
    area=150.0,
    price=60_000_000,  # 400,000 ₽/м²
    deal_type="sale",
    kpi_params=KPIParams()
)

# Рынок: 300,000 ₽/м²
# Отклонение: +33% ❌
# Рентабельность: -25% ❌ (<15%)
# Вердикт: НЕ ВЫГОДНО
```

### Кастомные KPI

```python
# Более строгие требования
strict_kpi = KPIParams(
    min_yield=15.0,         # Мин. доходность 15%
    max_payback_years=7.0,  # Макс. окупаемость 7 лет
    min_profitability=20.0  # Мин. рентабельность 20%
)

result = await evaluator.evaluate(
    ...,
    kpi_params=strict_kpi
)
```

## Генерация рекомендаций

```python
def _generate_recommendation(
    self,
    verdict: str,
    deviation: float,
    kpi_results: Dict[str, bool]
) -> str:
    """Генерация текстовой рекомендации"""
    
    if verdict == "ВЫГОДНО":
        return (
            f"Лот имеет привлекательную цену ниже рынка на {abs(deviation):.0f}%. "
            "Все KPI соблюдены. Рекомендуется к приобретению."
        )
    
    elif verdict == "НЕ ВЫГОДНО":
        failed_kpi = [k for k, v in kpi_results.items() if not v]
        return (
            f"Цена лота выше рынка на {deviation:.0f}%. "
            f"Не соблюдены KPI: {', '.join(failed_kpi)}. "
            "Рекомендуется поиск альтернативных вариантов."
        )
    
    else:
        return (
            "Недостаточно данных для однозначной оценки. "
            "Рекомендуется дополнительный анализ."
        )
```

## Тесты

```bash
./ci-venv/bin/python3 -m pytest tests/test_lot_evaluator.py -v
```

```python
@pytest.mark.asyncio
async def test_evaluate_profitable_lot(mock_market_data):
    evaluator = LotEvaluator()
    
    result = await evaluator.evaluate(
        address="Test",
        latitude=55.7,
        longitude=37.6,
        segment="office",
        area=200.0,
        price=40_000_000,  # Ниже рынка
        deal_type="sale"
    )
    
    assert result.success
    assert result.verdict == "ВЫГОДНО"
    assert result.market_deviation < 0

@pytest.mark.asyncio
async def test_evaluate_unprofitable_lot(mock_market_data):
    evaluator = LotEvaluator()
    
    result = await evaluator.evaluate(
        address="Test",
        latitude=55.7,
        longitude=37.6,
        segment="office",
        area=200.0,
        price=80_000_000,  # Выше рынка
        deal_type="sale"
    )
    
    assert result.success
    assert result.verdict == "НЕ ВЫГОДНО"
    assert result.market_deviation > 0

@pytest.mark.asyncio
async def test_evaluate_custom_kpi():
    evaluator = LotEvaluator()
    
    strict_kpi = KPIParams(min_yield=20.0)
    
    result = await evaluator.evaluate(
        ...,
        kpi_params=strict_kpi
    )
    
    # Проверяем что использовались кастомные KPI
    assert result.kpi_results is not None
```
