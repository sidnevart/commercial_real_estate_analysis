# Риски и точки отказа

## Обзор

Документ описывает потенциальные риски, точки отказа и стратегии митигации для MVP системы анализа коммерческой недвижимости.

---

## Категории рисков

1. **Внешние сервисы** - зависимость от третьих сторон
2. **Данные** - качество и актуальность
3. **Инфраструктура** - серверы, сеть, хранилище
4. **Безопасность** - защита данных и доступа
5. **Пользовательский опыт** - ошибки ввода, непонимание

---

## 1. Риски внешних сервисов

### 1.1 Telegram Bot API

**Риск:** Недоступность Telegram API, rate limits, блокировка бота

**Вероятность:** Низкая
**Влияние:** Критическое (бот полностью недоступен)

**Митигация:**
```python
# bot/telegram_bot.py
from aiogram.exceptions import TelegramAPIError

@dp.errors()
async def error_handler(event: ErrorEvent):
    if isinstance(event.exception, TelegramAPIError):
        logger.error(f"Telegram API error: {event.exception}")
        # Retry logic с exponential backoff
        await asyncio.sleep(min(2 ** retry_count, 60))
```

**Мониторинг:**
- Алерт при >5 ошибок API за минуту
- Health check каждые 30 секунд

---

### 1.2 Yandex Geocoder API

**Риск:** Превышение лимита запросов, недоступность сервиса, неточное геокодирование

**Вероятность:** Средняя
**Влияние:** Высокое (Сценарий 1 и 2 не работают)

**Митигация:**
```python
# core/geocoder.py
class GeocoderService:
    async def geocode(self, address: str) -> GeocodingResult:
        # 1. Проверить кэш
        cached = await self._cache.get(address)
        if cached:
            return cached
        
        # 2. Попробовать Yandex
        try:
            result = await self._geocode_yandex(address)
        except Exception as e:
            logger.warning(f"Yandex geocoder failed: {e}")
            # 3. Fallback на OSM
            result = await self._geocode_osm(address)
        
        await self._cache.set(address, result)
        return result
```

**Мониторинг:**
- Счётчик использования API (data/daily_counter.json)
- Алерт при достижении 80% лимита

---

### 1.3 Google Sheets API

**Риск:** Истечение токена, превышение квоты, изменение структуры таблицы

**Вероятность:** Средняя
**Влияние:** Высокое (нет данных для анализа)

**Митигация:**
- Использование Service Account вместо OAuth
- Retry с exponential backoff
- Валидация структуры таблицы при старте

```python
# parser/google_sheets.py
async def validate_sheet_structure(self, sheet_id: str) -> bool:
    expected_columns = ["ID", "Адрес", "Площадь", "Цена", ...]
    actual_columns = await self.get_header_row(sheet_id)
    
    for col in expected_columns:
        if col not in actual_columns:
            logger.error(f"Missing column: {col}")
            return False
    return True
```

**Мониторинг:**
- Алерт при ошибках записи
- Ежедневная проверка структуры

---

### 1.4 ЦИАН (парсинг)

**Риск:** Блокировка IP, изменение вёрстки, капча, rate limits

**Вероятность:** Высокая
**Влияние:** Среднее (устаревшие данные, но бот работает)

**Митигация:**
- Пул прокси-серверов (proxy_pool.py)
- Ротация User-Agent
- Undetected ChromeDriver
- Feature flag для отключения

```python
# parser/driver_pool.py
class DriverPool:
    def __init__(self, proxies: List[str]):
        self.proxies = proxies
        self.failed_proxies = set()
    
    def get_driver(self) -> webdriver.Chrome:
        proxy = self._get_healthy_proxy()
        options = uc.ChromeOptions()
        options.add_argument(f'--proxy-server={proxy}')
        return uc.Chrome(options=options)
```

**Мониторинг:**
- Успешность парсинга (% успешных / всего)
- Время ответа ЦИАН
- Количество капч

---

## 2. Риски качества данных

### 2.1 Недостаточно аналогов

**Риск:** Для редких сегментов/районов мало данных

**Вероятность:** Средняя
**Влияние:** Среднее (неточные оценки)

**Митигация:**
```python
# core/market_analyzer.py
MIN_ANALOGS_FOR_RELIABLE = 5
MIN_ANALOGS_ABSOLUTE = 1

async def analyze(self, input: MarketAnalysisInput) -> MarketAnalysisResult:
    analogs = await self._find_analogs(input)
    
    if len(analogs) < MIN_ANALOGS_ABSOLUTE:
        return MarketAnalysisResult(
            success=False,
            error_message="Недостаточно данных для анализа"
        )
    
    if len(analogs) < MIN_ANALOGS_FOR_RELIABLE:
        result = self._calculate(analogs)
        result.warning = f"Найдено всего {len(analogs)} аналогов, точность может быть снижена"
        return result
```

**UX:**
- Чёткое сообщение пользователю
- Предложение расширить радиус поиска

---

### 2.2 Устаревшие данные

**Риск:** Цены в базе не соответствуют текущему рынку

**Вероятность:** Средняя
**Влияние:** Высокое (неверные рекомендации)

**Митигация:**
- Ежедневный парсинг (scheduler_v2.py)
- Маркировка возраста данных
- Исключение старых предложений из анализа

```python
# core/market_analyzer.py
MAX_DATA_AGE_DAYS = 30

def _filter_fresh_analogs(self, analogs: List[Analog]) -> List[Analog]:
    cutoff = datetime.now() - timedelta(days=MAX_DATA_AGE_DAYS)
    return [a for a in analogs if a.parsed_at >= cutoff]
```

---

### 2.3 Ошибки геокодирования

**Риск:** Неверные координаты → неверная выборка аналогов

**Вероятность:** Средняя
**Влияние:** Высокое

**Митигация:**
- Подтверждение адреса пользователем
- Проверка что координаты в Москве/МО
- Fallback на OSM при несовпадении

```python
# core/geocoder.py
MOSCOW_BBOX = {
    'min_lat': 55.14,
    'max_lat': 56.02,
    'min_lon': 36.80,
    'max_lon': 37.97
}

def _validate_coords(self, lat: float, lon: float) -> bool:
    return (MOSCOW_BBOX['min_lat'] <= lat <= MOSCOW_BBOX['max_lat'] and
            MOSCOW_BBOX['min_lon'] <= lon <= MOSCOW_BBOX['max_lon'])
```

---

## 3. Инфраструктурные риски

### 3.1 Недоступность сервера

**Риск:** Сервер 185.207.1.67 недоступен

**Вероятность:** Низкая
**Влияние:** Критическое

**Митигация:**
- Docker контейнеры с auto-restart
- Health check в docker-compose
- Внешний мониторинг (UptimeRobot, Pingdom)

```yaml
# docker-compose.yml
services:
  bot:
    restart: always
    healthcheck:
      test: ["CMD", "python", "-c", "import core.healthcheck; core.healthcheck.check()"]
      interval: 30s
      timeout: 10s
      retries: 3
```

---

### 3.2 Переполнение диска

**Риск:** Логи/данные заполняют диск

**Вероятность:** Средняя
**Влияние:** Высокое

**Митигация:**
```bash
# scripts/cleanup.sh
#!/bin/bash
# Ротация логов
find /app/logs -name "*.log" -mtime +7 -delete

# Очистка старого кэша
find /app/data -name "*.cache" -mtime +30 -delete
```

Добавить в cron:
```
0 3 * * * /app/scripts/cleanup.sh
```

---

### 3.3 Утечка памяти

**Риск:** Бот потребляет всё больше памяти

**Вероятность:** Средняя (Selenium)
**Влияние:** Среднее

**Митигация:**
- Пул драйверов с периодическим обновлением
- Мониторинг памяти
- Автоматический перезапуск при >80% памяти

```python
# core/healthcheck.py
import psutil

def check_memory() -> bool:
    memory = psutil.virtual_memory()
    if memory.percent > 80:
        logger.warning(f"High memory usage: {memory.percent}%")
        return False
    return True
```

---

## 4. Риски безопасности

### 4.1 Утечка API ключей

**Риск:** Ключи попадают в Git или логи

**Вероятность:** Низкая
**Влияние:** Критическое

**Митигация:**
- Все ключи в .env (не в config.yaml)
- .env в .gitignore
- Маскирование в логах

```python
# core/config.py
import re

def mask_secrets(text: str) -> str:
    patterns = [
        r'(api_key["\']?\s*[:=]\s*["\']?)([^"\']+)',
        r'(token["\']?\s*[:=]\s*["\']?)([^"\']+)',
        r'(password["\']?\s*[:=]\s*["\']?)([^"\']+)',
    ]
    for pattern in patterns:
        text = re.sub(pattern, r'\1***MASKED***', text, flags=re.IGNORECASE)
    return text
```

---

### 4.2 Несанкционированный доступ к админке

**Риск:** Злоумышленник получает доступ к /admin

**Вероятность:** Низкая
**Влияние:** Высокое

**Митигация:**
```python
# bot/handlers/admin.py
ADMIN_USER_IDS = [123456789, 987654321]  # Из .env

@router.message(Command("admin"))
async def admin_command(message: Message):
    if message.from_user.id not in ADMIN_USER_IDS:
        logger.warning(f"Unauthorized admin access attempt: {message.from_user.id}")
        await message.answer("⛔ Доступ запрещён")
        return
    ...
```

**Дополнительно:**
- Логирование всех действий админов
- Двухфакторная аутентификация (опционально)

---

### 4.3 DDoS / Spam

**Риск:** Массовые запросы к боту

**Вероятность:** Низкая
**Влияние:** Среднее

**Митигация:**
```python
# bot/middlewares/throttling.py
from aiogram import BaseMiddleware
from collections import defaultdict
from datetime import datetime, timedelta

class ThrottlingMiddleware(BaseMiddleware):
    def __init__(self, rate_limit: int = 10, period: int = 60):
        self.rate_limit = rate_limit
        self.period = period
        self.users = defaultdict(list)
    
    async def __call__(self, handler, event, data):
        user_id = event.from_user.id
        now = datetime.now()
        
        # Очистка старых записей
        self.users[user_id] = [
            t for t in self.users[user_id]
            if now - t < timedelta(seconds=self.period)
        ]
        
        if len(self.users[user_id]) >= self.rate_limit:
            await event.answer("Слишком много запросов. Подождите минуту.")
            return
        
        self.users[user_id].append(now)
        return await handler(event, data)
```

---

## 5. Пользовательские риски

### 5.1 Некорректный ввод данных

**Риск:** Пользователь вводит невалидные данные

**Вероятность:** Высокая
**Влияние:** Низкое

**Митигация:**
- Валидация на каждом шаге
- Чёткие сообщения об ошибках
- Примеры корректного ввода

```python
# bot/handlers/lot_evaluation.py
async def process_area(message: Message, state: FSMContext):
    try:
        area = float(message.text.replace(',', '.'))
        if area <= 0:
            raise ValueError("Площадь должна быть положительной")
        if area > 100000:
            raise ValueError("Площадь слишком большая. Проверьте значение")
    except ValueError as e:
        await message.answer(f"❌ {e}\n\nВведите площадь числом, например: 500")
        return
    
    await state.update_data(area=area)
    ...
```

---

### 5.2 Непонимание результатов

**Риск:** Пользователь неправильно интерпретирует вердикт

**Вероятность:** Средняя
**Влияние:** Среднее (репутационный)

**Митигация:**
- Дисклеймер в результатах
- Расшифровка каждого показателя
- Кнопка "❓ Пояснение"

```python
DISCLAIMER = """
⚠️ Важно: результаты анализа носят информационный характер 
и не являются инвестиционной рекомендацией. 
Перед принятием решения рекомендуется провести 
дополнительную проверку объекта.
"""
```

---

## 6. Матрица рисков

| Риск | Вероятность | Влияние | Приоритет | Статус митигации |
|------|-------------|---------|-----------|------------------|
| Telegram API недоступен | Низкая | Критическое | P0 | ✅ Есть |
| ЦИАН блокировка | Высокая | Среднее | P1 | ✅ Есть |
| Yandex Geocoder лимит | Средняя | Высокое | P0 | ✅ Есть |
| Мало аналогов | Средняя | Среднее | P2 | ✅ Есть |
| Устаревшие данные | Средняя | Высокое | P1 | ✅ Есть |
| Утечка ключей | Низкая | Критическое | P0 | ✅ Есть |
| Несанкц. доступ | Низкая | Высокое | P1 | ✅ Есть |
| Некорректный ввод | Высокая | Низкое | P2 | ✅ Есть |
| DDoS | Низкая | Среднее | P2 | ⚠️ Частично |
| Утечка памяти | Средняя | Среднее | P2 | ⚠️ Частично |

---

## 7. Рекомендации

1. **Немедленно**: Настроить внешний мониторинг (UptimeRobot)
2. **Краткосрочно**: Добавить throttling middleware
3. **Среднесрочно**: Реализовать полноценный мониторинг с алертами
4. **Долгосрочно**: Рассмотреть резервный сервер

---

## 8. Контакты для эскалации

| Уровень | Ответственный | Контакт |
|---------|---------------|---------|
| L1 | Поддержка бота | @support_bot |
| L2 | Разработчик | @developer |
| L3 | Администратор | @admin |
