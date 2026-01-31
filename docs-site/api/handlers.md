# API Handlers

Обзор API хэндлеров Telegram бота.

## Структура

```
bot/handlers/
├── __init__.py          # Регистрация роутеров
├── market_analysis.py   # /market - анализ рынка
├── lot_evaluation.py    # /evaluate - оценка лота
└── admin.py             # /admin - администрирование
```

## Регистрация роутеров

```python
# bot/handlers/__init__.py
from aiogram import Router

from .market_analysis import router as market_router
from .lot_evaluation import router as evaluation_router
from .admin import router as admin_router

def register_handlers(dp):
    """Регистрация всех хэндлеров"""
    dp.include_router(market_router)
    dp.include_router(evaluation_router)
    dp.include_router(admin_router)
```

## Команды

| Команда | Хэндлер | Описание |
|---------|---------|----------|
| `/start` | common | Приветствие |
| `/help` | common | Справка |
| `/market` | market_analysis | Анализ рынка |
| `/evaluate` | lot_evaluation | Оценка лота |
| `/admin` | admin | Админ-панель |
| `/cancel` | common | Отмена операции |

## FSM States

### MarketAnalysisStates

```python
class MarketAnalysisStates(StatesGroup):
    waiting_for_address = State()       # Ожидание ввода адреса
    confirming_address = State()        # Подтверждение геолокации
    waiting_for_segment = State()       # Выбор сегмента
    waiting_for_area = State()          # Ввод площади
    waiting_for_deal_type = State()     # Выбор типа сделки
    showing_results = State()           # Отображение результатов
```

### EvaluationStates

```python
class EvaluationStates(StatesGroup):
    waiting_for_address = State()       # Ожидание адреса
    confirming_address = State()        # Подтверждение адреса
    waiting_for_segment = State()       # Выбор сегмента
    waiting_for_area = State()          # Ввод площади
    waiting_for_price = State()         # Ввод цены
    waiting_for_deal_type = State()     # Тип сделки
    waiting_for_kpi = State()           # KPI параметры
    showing_results = State()           # Результаты
```

### AdminStates

```python
class AdminStates(StatesGroup):
    main_menu = State()                 # Главное меню админки
    feature_flags = State()             # Управление флагами
    parser_control = State()            # Управление парсером
    stats = State()                     # Статистика
```

## Callback Data

### Форматы

```python
# Подтверждение адреса
"confirm_address"
"retry_address"

# Выбор сегмента
"segment:office"
"segment:retail"
"segment:psn"

# Тип сделки
"deal:sale"
"deal:rent"

# KPI
"kpi:default"
"kpi:custom"

# Админка
"admin:flags"
"admin:parser"
"admin:stats"
"flag:toggle:PARSER_ENABLED"
```

## Keyboards

### Подтверждение адреса

```python
def get_address_confirm_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(
                text="✅ Подтвердить",
                callback_data="confirm_address"
            ),
            InlineKeyboardButton(
                text="❌ Ввести заново",
                callback_data="retry_address"
            )
        ]
    ])
```

### Выбор сегмента

```python
def get_segment_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🏢 Офис", callback_data="segment:office")],
        [InlineKeyboardButton(text="🏪 Street Retail", callback_data="segment:retail")],
        [InlineKeyboardButton(text="🏭 ПСН", callback_data="segment:psn")],
    ])
```

### Тип сделки

```python
def get_deal_type_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="💰 Продажа", callback_data="deal:sale"),
            InlineKeyboardButton(text="🔑 Аренда", callback_data="deal:rent")
        ]
    ])
```

## Error Handling

```python
@router.error()
async def handler_error(event: ErrorEvent):
    """Глобальный обработчик ошибок хэндлеров"""
    logger.error(f"Handler error: {event.exception}", exc_info=True)
    
    # Отправляем пользователю сообщение об ошибке
    if event.update.message:
        await event.update.message.answer(
            "❌ Произошла ошибка при обработке запроса.\n"
            "Попробуйте позже или используйте /cancel для отмены."
        )
    elif event.update.callback_query:
        await event.update.callback_query.answer(
            "Произошла ошибка",
            show_alert=True
        )
```

## Middleware

### Logging Middleware

```python
class LoggingMiddleware(BaseMiddleware):
    async def __call__(self, handler, event, data):
        logger.info(f"Update: {event.event_type} from {event.from_user.id}")
        start = time.time()
        result = await handler(event, data)
        logger.info(f"Handled in {time.time() - start:.3f}s")
        return result
```

### Private Chat Middleware

```python
class PrivateChatMiddleware(BaseMiddleware):
    async def __call__(self, handler, event, data):
        if FLAGS.private_chat_mode:
            if event.chat.type != 'private':
                return  # Игнорируем групповые чаты
        return await handler(event, data)
```

## Тестирование

### Unit тесты хэндлеров

```bash
# Все хэндлеры
./ci-venv/bin/python3 -m pytest tests/test_handlers_*.py -v

# Конкретный модуль
./ci-venv/bin/python3 -m pytest tests/test_handlers_market.py -v

# С покрытием
./ci-venv/bin/python3 -m pytest tests/test_handlers_*.py \
    --cov=bot/handlers \
    --cov-report=term-missing
```

### Статистика тестов

| Модуль | Тестов | Покрытие |
|--------|--------|----------|
| market_analysis.py | 25 | 85% |
| lot_evaluation.py | 38 | 82% |
| admin.py | 35 | 86% |
| **Всего** | **98** | **84%** |
