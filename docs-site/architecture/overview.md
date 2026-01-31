# Обзор архитектуры

Высокоуровневый обзор архитектуры платформы.

## Компоненты системы

```mermaid
graph TB
    subgraph "Внешние сервисы"
        TG[Telegram API]
        CIAN[CIAN.ru]
        TORGI[Торговые площадки]
        YANDEX[Yandex Geocoder]
        GSHEETS[Google Sheets]
    end

    subgraph "Telegram Bot"
        BOT[RealEstateBot]
        HANDLERS[Handlers]
        FSM[FSM States]
    end

    subgraph "Core"
        ANALYZER[MarketAnalyzer]
        EVALUATOR[LotEvaluator]
        GEOCODER[Geocoder]
        CONFIG[Config]
        FLAGS[FeatureFlags]
    end

    subgraph "Parser"
        PARSER[main_v2]
        CIAN_P[CianParser]
        TORGI_P[TorgiParser]
        SHEETS[GoogleSheets]
    end

    subgraph "Storage"
        DEDUP[(DeduplicationDB)]
        CACHE[(Cache)]
    end

    TG <--> BOT
    BOT --> HANDLERS
    HANDLERS --> FSM
    HANDLERS --> ANALYZER
    HANDLERS --> EVALUATOR
    HANDLERS --> GEOCODER
    
    ANALYZER --> CONFIG
    EVALUATOR --> CONFIG
    GEOCODER --> YANDEX
    
    PARSER --> CIAN_P
    PARSER --> TORGI_P
    CIAN_P --> CIAN
    TORGI_P --> TORGI
    PARSER --> SHEETS
    SHEETS --> GSHEETS
    
    PARSER --> DEDUP
    PARSER --> BOT
```

## Потоки данных

### 1. Анализ рынка (`/market`)

```mermaid
sequenceDiagram
    participant U as User
    participant B as Bot
    participant G as Geocoder
    participant A as MarketAnalyzer
    participant S as GoogleSheets

    U->>B: /market
    B->>U: Введите адрес
    U->>B: Москва, Тверская 1
    B->>G: geocode_address()
    G-->>B: GeocodeResult
    B->>U: Подтвердите локацию
    U->>B: ✅ Подтвердить
    B->>U: Выберите сегмент
    U->>B: Офис
    B->>U: Введите площадь
    U->>B: 150
    B->>U: Тип сделки?
    U->>B: Аренда
    B->>A: analyze_market()
    A->>S: find_analogs()
    S-->>A: [Analog1, Analog2, ...]
    A-->>B: MarketAnalysisResult
    B->>U: 📊 Результат анализа
```

### 2. Оценка лота (`/evaluate`)

```mermaid
sequenceDiagram
    participant U as User
    participant B as Bot
    participant G as Geocoder
    participant E as LotEvaluator
    participant A as MarketAnalyzer

    U->>B: /evaluate
    B->>U: Введите адрес
    U->>B: Москва, Проспект Мира 5
    B->>G: geocode_address()
    G-->>B: GeocodeResult
    B->>U: Выберите сегмент
    U->>B: Retail
    B->>U: Введите площадь
    U->>B: 200
    B->>U: Введите цену
    U->>B: 25 млн
    B->>U: Тип сделки?
    U->>B: Покупка
    B->>U: База сравнения?
    U->>B: Авто
    B->>U: KPI?
    U->>B: По умолчанию
    B->>E: evaluate_lot()
    E->>A: get_market_data()
    A-->>E: MarketData
    E-->>B: LotEvaluationResult
    B->>U: 📈 Результат оценки
```

## Архитектурные решения

### FSM (Finite State Machine)

Используем aiogram FSM для управления диалогами:

```python
class MarketAnalysisStates(StatesGroup):
    waiting_for_address = State()
    confirming_location = State()
    selecting_segment = State()
    entering_area = State()
    selecting_deal_type = State()
    processing = State()
```

**Почему FSM:**
- Чёткое управление состоянием диалога
- Изоляция данных между пользователями
- Возможность отмены на любом шаге
- Навигация "Назад"

### Feature Flags

Централизованное управление фичами:

```python
class FeatureFlags:
    parser_enabled: bool = True
    gpt_enabled: bool = True
    private_chat_mode: bool = False
    test_mode: bool = False
```

**Преимущества:**
- Включение/выключение фич без деплоя
- A/B тестирование
- Gradual rollout
- Kill switch для проблемных фич

### Deduplication

SQLite база для дедупликации лотов:

```mermaid
erDiagram
    LOTS {
        string id PK
        string address
        float area
        float price
        string notice_number
        datetime created_at
    }
    
    OFFERS {
        string id PK
        string lot_id FK
        string source
        string url
        float price
        datetime created_at
    }
    
    LOTS ||--o{ OFFERS : has
```

### Кэширование

- Геокодирование: in-memory cache с TTL
- Аналоги: optional Redis/file cache
- Google Sheets: batch requests

## Масштабирование

### Текущие ограничения

1. **Один инстанс бота** — aiogram polling
2. **SQLite** — не подходит для высокой нагрузки
3. **Google Sheets** — rate limits

### Возможные улучшения

1. **Webhooks** вместо polling для бота
2. **PostgreSQL** вместо SQLite
3. **Redis** для кэширования и очередей
4. **Celery** для фоновых задач парсинга
