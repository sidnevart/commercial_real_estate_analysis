# Контекст проекта и договорённости

## Текущий статус

### Что работает сейчас
1. ✅ Ежедневный парсинг лотов с torgi.gov.ru (04:00 МСК)
2. ✅ Поиск аналогов на CIAN
3. ✅ Расчёт метрик (доходность, капитализация)
4. ✅ Telegram-уведомления в группу (12:00 МСК)
5. ✅ Команда `/analogs [адрес]` для поиска аналогов
6. ✅ Кнопки "Аналоги" и "Использование" в карточках лотов

### Что добавляем (MVP)
1. 🔄 Сценарий 1: Анализ рынка по адресу (интерактивный диалог)
2. 🔄 Сценарий 2: Оценка конкретного лота по KPI
3. 🔄 Админка для настройки параметров
4. 🔄 Toggle для отключения парсера
5. 🔄 Локальный режим разработки

## Технические договорённости

### Именование

| Категория | Соглашение | Пример |
|-----------|------------|--------|
| Файлы Python | snake_case | `market_analyzer.py` |
| Классы | PascalCase | `MarketAnalyzer` |
| Функции | snake_case | `calculate_yield` |
| Константы | UPPER_SNAKE | `DEFAULT_RADIUS_KM` |
| Handlers | `handle_*` или `*_handler` | `handle_address_input` |
| Callbacks | `*_callback` | `segment_callback` |

### Структура хэндлеров (aiogram 3.x)

```python
# Пример хэндлера с состояниями
from aiogram import Router
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup

router = Router()

class MarketAnalysisStates(StatesGroup):
    waiting_for_address = State()
    waiting_for_segment = State()
    waiting_for_area = State()
    waiting_for_deal_type = State()
    confirm_location = State()

@router.message(MarketAnalysisStates.waiting_for_address)
async def handle_address(message: types.Message, state: FSMContext):
    # Обработка ввода адреса
    pass
```

### Обработка ошибок

```python
# Стандартный паттерн обработки ошибок
import logging

logger = logging.getLogger(__name__)

async def some_handler(message: types.Message):
    try:
        # Основная логика
        result = await process_something()
        await message.answer(result)
    except ValidationError as e:
        logger.warning(f"Validation error: {e}")
        await message.answer(f"❌ Ошибка: {e}")
    except ExternalServiceError as e:
        logger.error(f"External service error: {e}")
        await message.answer("⚠️ Сервис временно недоступен. Попробуйте позже.")
    except Exception as e:
        logger.exception(f"Unexpected error: {e}")
        await message.answer("❌ Произошла ошибка. Попробуйте позже.")
```

### Конфигурация

Приоритет источников:
1. Переменные окружения (для секретов)
2. config.yaml (основные настройки)
3. DEFAULT_CONFIG в core/config.py (дефолты)

```python
# Чтение конфигурации
from core.config import CONFIG

radius = CONFIG.get('area_search_radius', 5)  # дефолт 5
```

### Логирование

```python
import logging

logger = logging.getLogger(__name__)

# Уровни использования:
# DEBUG - отладочная информация
# INFO - нормальные события (запуск, завершение)
# WARNING - нештатные ситуации, которые не влияют на работу
# ERROR - ошибки, которые влияют на функционал
# CRITICAL - критические ошибки, требующие вмешательства

logger.info("🚀 Starting market analysis...")
logger.debug(f"Processing address: {address}")
logger.warning(f"⚠️ No analogs found for {address}")
logger.error(f"❌ Failed to geocode: {e}")
```

## Ограничения MVP

### НЕ реализуем
- ❌ Визуальные дашборды
- ❌ Хранение истории запросов
- ❌ Автоматический парсинг объявлений (кроме существующего)
- ❌ Пользовательские аккаунты и авторизация
- ❌ Веб-интерфейс

### Допущения
1. Геокодер может не найти адрес → запрашиваем повторный ввод
2. Аналогов может не быть → показываем предупреждение
3. Данные CIAN могут быть неточными → указываем это в disclaimer
4. GPT может быть недоступен → работаем без субъективного мнения

## Инфраструктура

### Production сервер
- IP: 185.207.1.67
- User: root
- Приложение: Docker containers
- Расписание: парсинг 04:00 МСК, отправка 12:00 МСК

### Локальная разработка
- venv уже настроена (`ci-venv/`)
- Активация: `source ci-venv/bin/activate`
- Запуск бота: `python run_bot.py`
- Тесты: `pytest`

### Переменные окружения (для локальной разработки)

```bash
# .env файл (не коммитить!)
TELEGRAM_BOT_TOKEN=your_bot_token
YANDEX_GEOCODER_API_KEY=your_key
```

## Чеклист перед коммитом

- [ ] Код проходит линтер (без критических ошибок)
- [ ] Тесты проходят (`pytest`)
- [ ] Новый функционал покрыт тестами
- [ ] Обновлена документация (если нужно)
- [ ] Нет hardcoded секретов в коде
- [ ] Логирование добавлено для ключевых точек
