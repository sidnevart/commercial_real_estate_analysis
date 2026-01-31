# Geocoder API

API геокодирования адресов.

## Обзор

`core/geocoder.py` предоставляет геокодирование через Yandex Geocoder API.

## Использование

```python
from core.geocoder import geocode_address

result = await geocode_address("Москва, Тверская 12")

if result.success:
    print(f"Адрес: {result.normalized_address}")
    print(f"Координаты: {result.latitude}, {result.longitude}")
    print(f"Район: {result.district}")
else:
    print(f"Ошибка: {result.error_message}")
```

## API

### GeocodingResult

```python
@dataclass
class GeocodingResult:
    """Результат геокодирования"""
    success: bool
    normalized_address: str = ""    # Нормализованный адрес
    latitude: float = 0.0           # Широта
    longitude: float = 0.0          # Долгота
    district: str = ""              # Район
    city: str = ""                  # Город
    source: str = ""                # Источник (yandex/osm)
    error_message: str = ""         # Сообщение об ошибке
    
    @property
    def coords(self) -> Tuple[float, float]:
        """Координаты как tuple"""
        return (self.latitude, self.longitude)
    
    def to_dict(self) -> Dict[str, Any]:
        """Конвертация в dict"""
        return {
            'success': self.success,
            'normalized_address': self.normalized_address,
            'latitude': self.latitude,
            'longitude': self.longitude,
            'district': self.district,
            'city': self.city,
            'source': self.source,
        }
```

### GeocoderService

```python
class GeocoderService:
    """Сервис геокодирования"""
    
    def __init__(self):
        self._yandex_api_key = CONFIG.get('yandex_geocoder_api_key')
        self._cache: Dict[str, GeocodingResult] = {}
    
    async def geocode(self, address: str) -> GeocodingResult:
        """
        Геокодирование адреса.
        
        Args:
            address: Исходный адрес
            
        Returns:
            GeocodingResult с координатами или ошибкой
            
        Features:
            - Кэширование результатов
            - Нормализация адреса
            - Получение района и города
        """
    
    def clear_cache(self):
        """Очистка кэша"""
        self._cache.clear()

# Глобальный экземпляр
geocoder_service = GeocoderService()

# Shortcut функция
async def geocode_address(address: str) -> GeocodingResult:
    return await geocoder_service.geocode(address)
```

## Yandex Geocoder API

### Request

```
GET https://geocode-maps.yandex.ru/1.x/
```

| Параметр | Описание |
|----------|----------|
| `apikey` | API ключ |
| `geocode` | Адрес для поиска |
| `format` | json |
| `results` | Количество результатов (1) |
| `lang` | ru_RU |

### Response

```json
{
  "response": {
    "GeoObjectCollection": {
      "featureMember": [
        {
          "GeoObject": {
            "Point": {
              "pos": "37.609371 55.763305"
            },
            "metaDataProperty": {
              "GeocoderMetaData": {
                "text": "Россия, Москва, Тверская улица, 12",
                "Address": {
                  "Components": [
                    {"kind": "country", "name": "Россия"},
                    {"kind": "locality", "name": "Москва"},
                    {"kind": "district", "name": "Тверской район"},
                    {"kind": "street", "name": "Тверская улица"},
                    {"kind": "house", "name": "12"}
                  ]
                }
              }
            }
          }
        }
      ]
    }
  }
}
```

## Конфигурация

```yaml
# config.yaml
yandex_geocoder_api_key: YOUR_API_KEY
```

Или через ENV:

```bash
export YANDEX_GEOCODER_API_KEY=YOUR_API_KEY
```

## Получение API ключа

1. Перейдите на [developer.tech.yandex.ru](https://developer.tech.yandex.ru/)
2. Создайте приложение
3. Подключите API "Геокодер"
4. Скопируйте API ключ

::: warning Лимиты
Бесплатный тариф: 1000 запросов в день
:::

## Кэширование

Результаты кэшируются по нормализованному адресу (lowercase):

```python
# Первый запрос - обращение к API
result1 = await geocode_address("Москва, Тверская 12")

# Второй запрос - из кэша
result2 = await geocode_address("москва, тверская 12")
```

Очистка кэша:

```python
geocoder_service.clear_cache()
```

## Обработка ошибок

```python
result = await geocode_address("несуществующий адрес xyz123")

if not result.success:
    # result.error_message содержит причину
    print(result.error_message)
```

Возможные ошибки:
- `"Пустой адрес"` — передана пустая строка
- `"Не удалось определить координаты адреса"` — адрес не найден
- `"Network error: ..."` — проблемы с сетью

## Примеры

### Базовое использование

```python
async def process_user_address(address: str):
    result = await geocode_address(address)
    
    if not result.success:
        return f"❌ Адрес не найден: {result.error_message}"
    
    return (
        f"📍 {result.normalized_address}\n"
        f"🗺 {result.latitude}, {result.longitude}\n"
        f"📌 Район: {result.district}"
    )
```

### В handler'е бота

```python
@router.message(MarketAnalysisStates.waiting_for_address)
async def process_address(message: Message, state: FSMContext):
    result = await geocode_address(message.text)
    
    if not result.success:
        await message.answer(
            "❌ *Адрес не найден*\n\n"
            "Попробуйте ввести полный адрес с городом.",
            parse_mode="Markdown"
        )
        return
    
    await state.update_data(
        address=result.normalized_address,
        latitude=result.latitude,
        longitude=result.longitude,
        district=result.district
    )
    
    await message.answer(
        f"📍 Найден: {result.normalized_address}\n"
        "Подтвердите адрес:",
        reply_markup=get_confirm_keyboard()
    )
```

## Тесты

```bash
./ci-venv/bin/python3 -m pytest tests/test_geocoder.py -v
```

```python
@pytest.mark.asyncio
async def test_geocode_valid_address():
    result = await geocode_address("Москва, Тверская 12")
    
    assert result.success
    assert "Тверская" in result.normalized_address
    assert result.latitude > 55
    assert result.longitude > 37
    assert result.source == "yandex"

@pytest.mark.asyncio
async def test_geocode_invalid_address():
    result = await geocode_address("xyz123 несуществующий")
    
    assert not result.success
    assert result.error_message

@pytest.mark.asyncio
async def test_geocode_empty_address():
    result = await geocode_address("")
    
    assert not result.success
    assert "Пустой адрес" in result.error_message
```
