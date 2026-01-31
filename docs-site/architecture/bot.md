# Telegram Bot

Архитектура Telegram-бота на базе aiogram 3.x.

## Обзор

Бот реализует интерактивный диалог с пользователем для:
- **Анализа рынка** (`/market`) — поиск аналогов по адресу
- **Оценки лота** (`/evaluate`) — оценка инвестиционной привлекательности
- **Администрирования** (`/admin`) — управление настройками

## Архитектура

```mermaid
graph TB
    subgraph "Entry Points"
        CMD["/market, /evaluate, /admin"]
    end
    
    subgraph "Handlers Layer"
        MA[market_analysis.py]
        LE[lot_evaluation.py]
        ADM[admin.py]
    end
    
    subgraph "FSM States"
        FSM_M[MarketAnalysisStates]
        FSM_E[EvaluationStates]
        FSM_A[AdminStates]
    end
    
    subgraph "Services"
        GEO[GeocoderService]
        MARKET[MarketAnalyzer]
        EVAL[LotEvaluator]
        FMT[MessageFormatter]
    end
    
    CMD --> MA
    CMD --> LE
    CMD --> ADM
    
    MA --> FSM_M
    LE --> FSM_E
    ADM --> FSM_A
    
    MA --> GEO
    MA --> MARKET
    LE --> GEO
    LE --> EVAL
    
    MA --> FMT
    LE --> FMT
```

## Структура файлов

```
bot/
├── __init__.py
├── telegram_bot.py        # Инициализация бота и dispatcher
├── bot_service.py         # Сервис запуска бота
├── message_formatter.py   # Форматирование сообщений
├── analog_search.py       # Поиск аналогов
└── handlers/
    ├── __init__.py        # Регистрация роутеров
    ├── market_analysis.py # /market flow (25 тестов)
    ├── lot_evaluation.py  # /evaluate flow (38 тестов)
    └── admin.py           # /admin flow (35 тестов)
```

## FSM (Finite State Machine)

Бот использует FSM для управления состоянием диалога.

### Market Analysis States

```python
class MarketAnalysisStates(StatesGroup):
    waiting_for_address = State()       # Ожидание адреса
    confirming_address = State()        # Подтверждение геолокации
    waiting_for_segment = State()       # Выбор сегмента
    waiting_for_area = State()          # Ввод площади
    waiting_for_deal_type = State()     # Выбор типа сделки
    showing_results = State()           # Показ результатов
```

### Flow диаграмма

```mermaid
stateDiagram-v2
    [*] --> waiting_for_address: /market
    waiting_for_address --> confirming_address: Адрес введён
    confirming_address --> waiting_for_segment: ✅ Подтвердить
    confirming_address --> waiting_for_address: ❌ Ввести заново
    waiting_for_segment --> waiting_for_area: Сегмент выбран
    waiting_for_area --> waiting_for_deal_type: Площадь введена
    waiting_for_deal_type --> showing_results: Тип выбран
    showing_results --> [*]: Завершение
    
    note right of confirming_address: Yandex Geocoder
    note right of waiting_for_segment: Office/Retail/PSN
    note right of waiting_for_deal_type: Sale/Rent
```

## Keyboards

### Inline Keyboards

```python
from aiogram.types import InlineKeyboardMarkup, InlineKeyboardButton

def get_confirm_keyboard() -> InlineKeyboardMarkup:
    """Клавиатура подтверждения адреса"""
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="✅ Подтвердить", callback_data="confirm_address"),
            InlineKeyboardButton(text="❌ Ввести заново", callback_data="retry_address")
        ]
    ])

def get_segment_keyboard() -> InlineKeyboardMarkup:
    """Клавиатура выбора сегмента"""
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🏢 Офис", callback_data="segment:office")],
        [InlineKeyboardButton(text="🏪 Street Retail", callback_data="segment:retail")],
        [InlineKeyboardButton(text="🏭 ПСН", callback_data="segment:psn")],
    ])
```

### Callback Data

```python
@router.callback_query(F.data == "confirm_address")
async def confirm_address(callback: CallbackQuery, state: FSMContext):
    await callback.answer()
    await state.set_state(MarketAnalysisStates.waiting_for_segment)
    await callback.message.edit_text(
        "Выберите сегмент:",
        reply_markup=get_segment_keyboard()
    )
```

## Message Formatter

Форматирование результатов анализа:

```python
class MessageFormatter:
    @staticmethod
    def format_market_result(result: MarketAnalysisResult) -> str:
        """Форматирование результата анализа рынка"""
        lines = [
            "📊 *Результаты анализа рынка*",
            "",
            f"📍 Адрес: {result.address}",
            f"🏢 Сегмент: {result.segment}",
            f"📐 Площадь: {result.area} м²",
            "",
            f"📈 Медианная цена: {result.median_price:,.0f} ₽/м²",
            f"📉 Мин. цена: {result.min_price:,.0f} ₽/м²",
            f"📈 Макс. цена: {result.max_price:,.0f} ₽/м²",
            "",
            f"🔍 Найдено аналогов: {len(result.analogs)}",
        ]
        return "\n".join(lines)
```

## Error Handling

```python
@router.error()
async def error_handler(event: ErrorEvent):
    """Глобальный обработчик ошибок"""
    logger.error(f"Error in handler: {event.exception}", exc_info=True)
    
    if event.update.message:
        await event.update.message.answer(
            "❌ Произошла ошибка. Попробуйте позже."
        )
```

## Конфигурация бота

```python
# bot/telegram_bot.py
from aiogram import Bot, Dispatcher
from aiogram.fsm.storage.memory import MemoryStorage

def create_bot() -> tuple[Bot, Dispatcher]:
    """Создание бота и диспетчера"""
    bot = Bot(token=CONFIG.get('telegram_bot_token'))
    
    storage = MemoryStorage()
    dp = Dispatcher(storage=storage)
    
    # Регистрация роутеров
    dp.include_router(market_router)
    dp.include_router(evaluation_router)
    dp.include_router(admin_router)
    
    return bot, dp
```

## Private Chat Mode

Для локальной разработки бот может работать только в приватном чате:

```python
# run_bot_local.py
async def main():
    # Включаем режим приватного чата
    os.environ['PRIVATE_CHAT_MODE'] = 'true'
    os.environ['TEST_MODE'] = 'true'
    
    bot, dp = create_bot()
    await dp.start_polling(bot)
```

## Middleware

```python
from aiogram import BaseMiddleware

class LoggingMiddleware(BaseMiddleware):
    async def __call__(self, handler, event, data):
        logger.info(f"Update: {event}")
        return await handler(event, data)

class PrivateChatMiddleware(BaseMiddleware):
    async def __call__(self, handler, event, data):
        if PRIVATE_CHAT_MODE and event.chat.type != 'private':
            return  # Игнорируем не-приватные чаты
        return await handler(event, data)
```
