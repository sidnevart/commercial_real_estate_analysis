# Доменные сущности и расчёты

## Глоссарий

### Основные термины

| Термин | Описание |
|--------|----------|
| **Лот** | Объект коммерческой недвижимости на торгах (torgi.gov.ru) |
| **Аналог (Offer)** | Похожее предложение с CIAN для сравнения |
| **Сегмент** | Тип недвижимости (офис, стрит-ритейл, склад и т.д.) |
| **ГАП** | Валовый арендный поток (годовой доход от аренды) |
| **Капитализация** | Разница между рыночной и текущей ценой |
| **Доходность** | Годовая доходность от аренды в % |

## Сегменты недвижимости

```python
SEGMENTS = [
    "Офис",           # Офисные помещения
    "Стрит-ритейл",   # Торговые помещения с выходом на улицу
    "ОСЗ / здание",   # Отдельно стоящие здания
    "Склад",          # Складские помещения
    "Производство",   # Производственные помещения
    "Земля",          # Земельные участки
    "Другое"          # Прочее
]
```

## Типы сделок

```python
DEAL_TYPES = [
    "Аренда",   # Аренда помещения
    "Покупка"   # Покупка помещения
]
```

## Формулы расчётов

### 1. Цена за м² (price_per_sqm)
```python
price_per_sqm = total_price / area
```

### 2. Медианная рыночная цена за м²
```python
from statistics import median
market_price_per_sqm = median([offer.price / offer.area for offer in analogs])
```

### 3. Рыночная стоимость объекта (market_value)
```python
market_value = market_price_per_sqm * lot.area
```

### 4. Капитализация
```python
capitalization_rub = market_value - lot.price
capitalization_percent = (capitalization_rub / lot.price) * 100
```

### 5. Валовый арендный поток (ГАП)
```python
# Медианная ставка аренды за м² в год
median_rent_per_sqm = median([rent_offer.price * 12 / rent_offer.area 
                               for rent_offer in rent_analogs])

# ГАП = годовой доход от аренды
gap_yearly = median_rent_per_sqm * lot.area
gap_monthly = gap_yearly / 12
```

### 6. Доходность (annual_yield_percent)
```python
annual_yield_percent = (gap_yearly / lot.price) * 100
```

### 7. Срок окупаемости (payback_years)
```python
payback_years = lot.price / gap_yearly
```

### 8. Отклонение от рынка
```python
market_deviation_percent = ((lot_price_per_sqm - market_price_per_sqm) 
                            / market_price_per_sqm) * 100
```

## KPI и пороговые значения

### Дефолтные пороги (из config.yaml)

| KPI | Параметр | Дефолт | Описание |
|-----|----------|--------|----------|
| Отклонение от рынка | `advantage_price_threshold` | -30% | Лот выгоден, если дешевле рынка на X% |
| Доходность | `market_yield_threshold` | 10% | Минимальная приемлемая доходность |
| Капитализация | `min_capitalization_threshold` | 500,000 ₽ | Минимальная капитализация |
| Отклонение от медианы | `market_deviation_threshold` | -15% | Предупреждение о переоценке |

### Логика вердикта "выгодно / невыгодно"

```python
def evaluate_lot(lot, kpi_thresholds):
    """
    Оценка лота по KPI
    
    Returns:
        (is_profitable: bool, verdict: str, explanation: str)
    """
    score = 0
    reasons = []
    
    # 1. Проверка доходности
    if lot.annual_yield_percent >= kpi_thresholds['yield']:
        score += 1
        reasons.append(f"✅ Доходность {lot.annual_yield_percent:.1f}% ≥ {kpi_thresholds['yield']}%")
    else:
        reasons.append(f"❌ Доходность {lot.annual_yield_percent:.1f}% < {kpi_thresholds['yield']}%")
    
    # 2. Проверка капитализации
    if lot.capitalization_percent >= kpi_thresholds['capitalization_percent']:
        score += 1
        reasons.append(f"✅ Капитализация {lot.capitalization_percent:.1f}%")
    else:
        reasons.append(f"❌ Капитализация {lot.capitalization_percent:.1f}%")
    
    # 3. Проверка отклонения от рынка
    if lot.market_deviation_percent <= kpi_thresholds['market_deviation']:
        score += 1
        reasons.append(f"✅ Цена ниже рынка на {abs(lot.market_deviation_percent):.1f}%")
    else:
        reasons.append(f"❌ Цена выше рынка на {lot.market_deviation_percent:.1f}%")
    
    is_profitable = score >= 2
    verdict = "ВЫГОДНО" if is_profitable else "НЕ ВЫГОДНО"
    
    return is_profitable, verdict, reasons
```

## Зона анализа

### Параметры поиска аналогов

```python
ANALYSIS_ZONE = {
    'radius_km': 5.0,           # Радиус поиска в км
    'area_tolerance': 0.5,       # ±50% от площади лота
    'same_segment': True,        # Тот же сегмент
    'same_deal_type': True,      # Тот же тип сделки
    'include_district': True,    # Включать весь район
}
```

### Фильтрация аналогов

```python
def filter_analogs(lot, all_offers, zone_params):
    """Фильтрация аналогов по параметрам зоны"""
    filtered = []
    
    for offer in all_offers:
        # 1. Проверка расстояния
        if offer.distance_to_lot > zone_params['radius_km']:
            continue
        
        # 2. Проверка площади (±50%)
        min_area = lot.area * (1 - zone_params['area_tolerance'])
        max_area = lot.area * (1 + zone_params['area_tolerance'])
        if not (min_area <= offer.area <= max_area):
            continue
        
        # 3. Проверка сегмента (если включено)
        if zone_params['same_segment'] and offer.segment != lot.segment:
            continue
        
        filtered.append(offer)
    
    return filtered
```

## Структура карточки результата

### Сценарий 1: Анализ рынка

```
📊 АНАЛИЗ РЫНКА

📍 Адрес: [нормализованный адрес]
🏗️ Сегмент: [сегмент]
📐 Площадь: [X] м²
💼 Тип сделки: [Аренда/Покупка]

💰 РЫНОЧНЫЕ ПОКАЗАТЕЛИ
• Медианная цена за м²: [X] ₽
• Диапазон цен: [min] — [max] ₽/м²
• Оценка объекта: [X] ₽
• ГАП (годовой): [X] ₽
• Количество аналогов: [N]

📝 КОММЕНТАРИЙ
[Краткое описание ситуации на рынке]

🔗 АНАЛОГИ
1. [адрес], [площадь] м², [цена] ₽ — [ссылка]
2. ...
```

### Сценарий 2: Оценка лота

```
🎯 ОЦЕНКА ЛОТА

📍 Адрес: [адрес]
🏗️ Сегмент: [сегмент]
📐 Площадь: [X] м²
💼 Тип сделки: [тип]

📊 ПОКАЗАТЕЛИ ОБЪЕКТА
• Цена за м²: [X] ₽
• Рыночная цена за м²: [X] ₽
• Отклонение от рынка: [±X]%

💰 ИНВЕСТИЦИОННЫЕ ПОКАЗАТЕЛИ
• ГАП: [X] ₽/год
• Доходность: [X]%
• Срок окупаемости: [X] лет
• Капитализация: [X] ₽ ([X]%)

🧠 ВЕРДИКТ: [ВЫГОДНО / НЕ ВЫГОДНО]

💡 ОБОСНОВАНИЕ
[Краткая цепочка расчёта и вывод]

🎯 ЦЕНА ОТСЕЧЕНИЯ
Для прохождения KPI цена должна быть ≤ [X] ₽

💬 МНЕНИЕ ИИ
[Субъективный комментарий]
```
