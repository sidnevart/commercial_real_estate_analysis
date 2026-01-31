# Структура проекта

Обзор организации кода в проекте.

## Дерево директорий

```
commercial_real_estate_analysis/
├── bot/                      # 🤖 Telegram бот
│   ├── handlers/             # FSM-хэндлеры команд
│   │   ├── admin.py          # /admin - панель администратора
│   │   ├── lot_evaluation.py # /evaluate - оценка лота
│   │   └── market_analysis.py# /market - анализ рынка
│   ├── telegram_bot.py       # Главный класс RealEstateBot
│   ├── bot_service.py        # Сервис запуска бота
│   └── message_formatter.py  # Форматирование сообщений
│
├── core/                     # 💼 Бизнес-логика
│   ├── config.py             # Загрузка конфигурации
│   ├── feature_flags.py      # Feature flags система
│   ├── geocoder.py           # Геокодирование адресов
│   ├── lot_evaluator.py      # Оценка лотов по KPI
│   ├── market_analyzer.py    # Анализ рыночных цен
│   ├── models.py             # Pydantic модели
│   └── database.py           # Работа с БД
│
├── parser/                   # 🔍 Парсинг данных
│   ├── main_v2.py            # Главный скрипт парсера
│   ├── cian_parser_v2.py     # Парсер CIAN
│   ├── torgi_async.py        # Парсер торговых площадок
│   ├── google_sheets.py      # Интеграция с Google Sheets
│   └── driver_pool.py        # Пул Selenium драйверов
│
├── tests/                    # 🧪 Тесты
│   ├── conftest.py           # Pytest фикстуры
│   ├── test_handlers_*.py    # Тесты хэндлеров (98 тестов)
│   └── test_*.py             # Unit-тесты core
│
├── scripts/                  # 📜 Скрипты
│   ├── deploy.sh             # Деплой скрипт
│   ├── diagnostics/          # Диагностические утилиты
│   └── utils/                # Вспомогательные скрипты
│
├── docs-site/                # 📚 VitePress документация
│   ├── .vitepress/           # Конфиг VitePress
│   └── *.md                  # Markdown страницы
│
├── .claude/                  # 🤖 AI-инфраструктура
│   ├── CLAUDE.md             # Контекст для агента
│   ├── skills/               # Навыки агента
│   └── commands/             # Команды агента
│
└── archive/                  # 📦 Архив (в .gitignore)
    ├── legacy_tests/         # Старые тесты
    ├── checkpoints/          # Checkpoint файлы
    └── data_snapshots/       # Снапшоты данных
```

## Ключевые файлы

### Корень проекта

| Файл | Описание |
|------|----------|
| `run_bot.py` | Точка входа для production бота |
| `run_bot_local.py` | Локальный запуск с PRIVATE_CHAT_MODE |
| `config.yaml` | Конфигурация (не в git) |
| `config.yaml.example` | Пример конфигурации |
| `requirements.txt` | Python зависимости |
| `Dockerfile` | Docker образ |
| `docker-compose.yml` | Docker Compose конфиг |

### Bot Handlers

```
bot/handlers/
├── __init__.py               # Экспорт роутеров
├── admin.py                  # AdminStates (4 состояния)
├── lot_evaluation.py         # LotEvaluationStates (12 состояний)
└── market_analysis.py        # MarketAnalysisStates (6 состояний)
```

### Core модули

```
core/
├── config.py                 # CONFIG dict, update_config()
├── feature_flags.py          # FeatureFlags класс
├── geocoder.py               # geocode_address() async
├── lot_evaluator.py          # LotEvaluator, evaluate_lot()
├── market_analyzer.py        # MarketAnalyzer, analyze_market()
└── models.py                 # Lot, Offer, PropertyClassification
```

## Зависимости между модулями

```mermaid
graph TD
    A[run_bot.py] --> B[bot/bot_service.py]
    B --> C[bot/telegram_bot.py]
    C --> D[bot/handlers/*]
    D --> E[core/market_analyzer.py]
    D --> F[core/lot_evaluator.py]
    D --> G[core/geocoder.py]
    E --> H[core/config.py]
    F --> H
    G --> H
    D --> I[core/feature_flags.py]
```

## Конвенции именования

### Файлы

- `snake_case` для Python файлов
- `kebab-case` для документации
- `PascalCase` для классов

### Функции

```python
# Async функции - с префиксом для понимания
async def geocode_address(address: str) -> GeocodeResult:
    ...

# Хэндлеры - cmd_ для команд, handle_ для callbacks
async def cmd_market(message: Message, state: FSMContext):
    ...

async def handle_address_confirm(callback: CallbackQuery, state: FSMContext):
    ...
```

### Состояния FSM

```python
class MarketAnalysisStates(StatesGroup):
    """Группа состояний для анализа рынка"""
    waiting_for_address = State()      # Ожидание ввода адреса
    confirming_location = State()      # Подтверждение геолокации
    selecting_segment = State()        # Выбор сегмента
    entering_area = State()            # Ввод площади
    selecting_deal_type = State()      # Выбор типа сделки
    processing = State()               # Обработка запроса
```
