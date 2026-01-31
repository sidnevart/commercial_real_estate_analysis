# Skill: Рефакторинг кода

## Когда использовать
- Код стал сложным для понимания
- Дублирование логики
- Функция делает слишком много
- Нужно улучшить тестируемость

## Принципы

### 1. Single Responsibility
Каждая функция/класс делает одну вещь.

```python
# ❌ Плохо: функция делает слишком много
async def process_lot(lot_data):
    # Валидация
    # Геокодирование  
    # Сохранение в БД
    # Отправка уведомления
    pass

# ✅ Хорошо: разделение на функции
async def validate_lot(lot_data) -> bool: ...
async def geocode_lot(lot_data) -> GeoResult: ...
async def save_lot(lot: Lot) -> int: ...
async def notify_lot(lot: Lot) -> None: ...
```

### 2. Dependency Injection
Передавай зависимости через параметры.

```python
# ❌ Плохо: жёсткая зависимость
async def analyze_market(address: str):
    geocoder = YandexGeocoder()  # Хардкод
    coords = await geocoder.geocode(address)

# ✅ Хорошо: зависимость через параметр
async def analyze_market(address: str, geocoder: Geocoder):
    coords = await geocoder.geocode(address)
```

### 3. Extract Method
Выноси повторяющийся код в отдельные функции.

```python
# ❌ Плохо: дублирование
@router.callback_query(F.data == "market_cancel")
async def market_cancel(callback, state):
    await state.clear()
    await callback.answer("Отменено")
    await callback.message.edit_text("Операция отменена.")

@router.callback_query(F.data == "eval_cancel")
async def eval_cancel(callback, state):
    await state.clear()
    await callback.answer("Отменено")
    await callback.message.edit_text("Операция отменена.")

# ✅ Хорошо: общая функция
async def handle_cancel(callback: types.CallbackQuery, state: FSMContext):
    await state.clear()
    await callback.answer("Отменено")
    await callback.message.edit_text("Операция отменена.")

@router.callback_query(F.data == "market_cancel")
async def market_cancel(callback, state):
    await handle_cancel(callback, state)
```

## Паттерны рефакторинга

### Извлечение сервиса

```python
# bot/services/geocoding_service.py

class GeocodingService:
    def __init__(self, geocoder: Geocoder):
        self.geocoder = geocoder
    
    async def get_location(self, address: str) -> Optional[Location]:
        result = await self.geocoder.geocode(address)
        if not result:
            return None
        return Location(
            lat=result['lat'],
            lon=result['lon'],
            formatted=result['formatted_address']
        )
```

### Извлечение валидатора

```python
# core/validators.py

def validate_area(value: str) -> tuple[bool, Optional[float], Optional[str]]:
    """
    Валидация площади.
    
    Returns:
        (is_valid, parsed_value, error_message)
    """
    try:
        area = float(value.replace(',', '.'))
        if area <= 0:
            return False, None, "Площадь должна быть положительной"
        if area > 1_000_000:
            return False, None, "Площадь слишком большая"
        return True, area, None
    except ValueError:
        return False, None, "Введите число"
```

### Извлечение форматтера

```python
# bot/formatters/result_formatter.py

class ResultFormatter:
    @staticmethod
    def format_market_result(result: MarketAnalysisResult) -> str:
        return (
            f"📊 *Результат анализа рынка*\n\n"
            f"📍 Адрес: {result.address}\n"
            f"📐 Площадь: {result.area} м²\n"
            f"💰 Средняя цена: {result.avg_price:,.0f} ₽/м²\n"
        )
```

## Чеклист рефакторинга

### Перед рефакторингом
- [ ] Тесты проходят
- [ ] Понимаю текущую логику
- [ ] Определил что именно рефакторить

### Во время рефакторинга
- [ ] Маленькие шаги (один рефакторинг за раз)
- [ ] Запуск тестов после каждого шага
- [ ] Не меняю поведение, только структуру

### После рефакторинга
- [ ] Тесты проходят
- [ ] Код читается легче
- [ ] Нет дублирования
- [ ] Функции делают одну вещь

## Команды

```bash
# Проверка перед рефакторингом
pytest tests/ -v

# Проверка после каждого изменения
pytest tests/ -x --tb=short
```
