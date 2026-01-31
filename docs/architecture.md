# Архитектура проекта Commercial Real Estate Analysis

## Общее описание

Платформа для анализа коммерческой недвижимости с Telegram-ботом для уведомлений и интерактивного анализа.

## Текущее состояние (до MVP)

### Основной функционал
1. **Парсинг лотов** с torgi.gov.ru (parser/)
2. **Поиск аналогов** на CIAN (parser/cian_parser_v2.py)
3. **Расчёт метрик** (доходность, капитализация, ГАП)
4. **Telegram-уведомления** о выгодных лотах (bot/)
5. **Хранение данных** в Google Sheets

### Архитектура слоёв

```
┌─────────────────────────────────────────────────────────────┐
│                    PRESENTATION LAYER                        │
│  ┌─────────────────┐  ┌─────────────────────────────────┐   │
│  │  Telegram Bot   │  │     Admin Commands (NEW)         │   │
│  │  (bot/)         │  │     /admin, /settings            │   │
│  └─────────────────┘  └─────────────────────────────────┘   │
├─────────────────────────────────────────────────────────────┤
│                    BUSINESS LOGIC LAYER                      │
│  ┌─────────────────┐  ┌─────────────────┐  ┌────────────┐   │
│  │ Market Analysis │  │ Lot Evaluation  │  │ KPI Engine │   │
│  │ (NEW)           │  │ (NEW)           │  │ (NEW)      │   │
│  └─────────────────┘  └─────────────────┘  └────────────┘   │
│  ┌─────────────────┐  ┌─────────────────────────────────┐   │
│  │ Analog Search   │  │ Message Formatter               │   │
│  │ (existing)      │  │ (existing)                      │   │
│  └─────────────────┘  └─────────────────────────────────┘   │
├─────────────────────────────────────────────────────────────┤
│                    DATA ACCESS LAYER                         │
│  ┌─────────────────┐  ┌─────────────────┐  ┌────────────┐   │
│  │ Google Sheets   │  │ SQLite Dedupe   │  │ Geocoding  │   │
│  │ (existing)      │  │ (existing)      │  │ (existing) │   │
│  └─────────────────┘  └─────────────────┘  └────────────┘   │
├─────────────────────────────────────────────────────────────┤
│                    EXTERNAL SERVICES                         │
│  ┌─────────────────┐  ┌─────────────────┐  ┌────────────┐   │
│  │ Torgi.gov.ru    │  │ CIAN            │  │ Nominatim  │   │
│  │ (parser)        │  │ (analogs)       │  │ (geocoder) │   │
│  └─────────────────┘  └─────────────────┘  └────────────┘   │
└─────────────────────────────────────────────────────────────┘
```

## Структура директорий

```
commercial_real_estate_analysis/
├── bot/                      # Telegram бот
│   ├── __init__.py
│   ├── telegram_bot.py       # Основной класс бота (RealEstateBot)
│   ├── bot_service.py        # Сервис управления ботом (BotService)
│   ├── analog_search.py      # Сервис поиска аналогов
│   ├── message_formatter.py  # Форматирование сообщений
│   └── README.md
├── core/                     # Ядро приложения
│   ├── __init__.py
│   ├── config.py             # Конфигурация (CONFIG)
│   ├── database.py           # SQLite для дедупликации
│   ├── deduplication_db.py   # Обёртка над дедупликацией
│   ├── models.py             # Модели данных (Lot, Offer)
│   └── healthcheck.py        # Проверка здоровья сервисов
├── parser/                   # Парсинг данных
│   ├── __init__.py
│   ├── main_v2.py            # Точка входа парсинга
│   ├── scheduler_v2.py       # Планировщик задач
│   ├── cian_parser_v2.py     # Парсер CIAN
│   ├── google_sheets.py      # Работа с Google Sheets
│   ├── geo_utils.py          # Геокодирование
│   └── ...
├── tests/                    # Тесты
├── docs/                     # Документация (NEW)
│   ├── architecture.md       # Этот файл
│   ├── domain.md             # Доменные сущности
│   ├── api_flows.md          # Сценарии диалогов
│   └── context.md            # Глоссарий
├── config.yaml               # Основная конфигурация
├── run_bot.py                # Точка входа для бота
├── run_parser.py             # Точка входа для парсера
├── requirements.txt          # Python зависимости
└── docker-compose.yml        # Docker конфигурация
```

## Модели данных

### Lot (core/models.py)
Лот с торгов - основная сущность. Содержит:
- Базовую информацию (id, name, address, area, price)
- Координаты (coords)
- Данные торгов (auction_type, notice_number, dates)
- Рассчитанные метрики (market_price_per_sqm, capitalization, annual_yield)

### Offer (core/models.py)
Предложение-аналог с CIAN:
- id, title, address, area, price, url
- type ('sale' | 'rent')
- lot_uuid (привязка к лоту)
- distance_to_lot, price_per_sqm

## Конфигурация (config.yaml)

Ключевые параметры:
- `telegram_bot_token` - токен Telegram бота
- `telegram_group_id` - ID группы для уведомлений
- `area_search_radius` - радиус поиска аналогов (км)
- `advantage_price_threshold` - порог выгодности по цене (%)
- `market_yield_threshold` - порог доходности (%)
- `min_capitalization_threshold` - минимальная капитализация (₽)

## Точки входа

1. **run_bot.py** - запуск Telegram бота + планировщик парсинга
2. **run_parser.py** - только парсинг (без бота)

## Внешние зависимости

- **aiogram 3.x** - Telegram Bot API
- **Google Sheets API** - хранение данных
- **Selenium/undetected-chromedriver** - парсинг CIAN
- **geopy** - геокодирование
- **openai** - GPT для анализа

---

## MVP: Новые компоненты

### Сценарий 1: Анализ рынка по адресу
- `bot/handlers/market_analysis.py` - хэндлеры диалога
- `core/market_analyzer.py` - бизнес-логика анализа
- `core/geocoder.py` - нормализация адреса + геометка

### Сценарий 2: Оценка лота
- `bot/handlers/lot_evaluation.py` - хэндлеры диалога
- `core/lot_evaluator.py` - бизнес-логика оценки
- `core/kpi_calculator.py` - расчёт KPI

### Админка
- `bot/handlers/admin.py` - админские команды
- `core/settings.py` - runtime-настройки

### Toggle для парсера
- `core/feature_flags.py` - флаги функций
- Флаг `parser_enabled` в config.yaml
