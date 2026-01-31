# Диаграмма компонентов

Визуализация компонентов системы и их взаимосвязей.

## Общая архитектура

```mermaid
graph TB
    subgraph "External Services"
        TG[Telegram API]
        CIAN[CIAN.ru]
        TORGI[torgi.gov.ru]
        YANDEX[Yandex Geocoder]
        GSHEETS[Google Sheets]
        GPT[GPT API]
    end
    
    subgraph "Telegram Bot"
        BOT[RealEstateBot]
        HANDLERS[Handlers]
        FSM[FSM Storage]
        FMT[MessageFormatter]
    end
    
    subgraph "Core Business Logic"
        ANALYZER[MarketAnalyzer]
        EVALUATOR[LotEvaluator]
        GEOCODER[GeocoderService]
        CONFIG[Config]
        FLAGS[FeatureFlags]
    end
    
    subgraph "Parser"
        PARSER_MAIN[main_v2.py]
        CIAN_P[CianParser]
        TORGI_P[TorgiParser]
        DRIVER[DriverPool]
        PROXY[ProxyPool]
    end
    
    subgraph "Data Storage"
        DEDUP[(DeduplicationDB)]
        CACHE[(OffersCache)]
    end
    
    %% External connections
    TG <-->|polling| BOT
    CIAN_P -->|selenium| CIAN
    TORGI_P -->|async| TORGI
    GEOCODER -->|http| YANDEX
    PARSER_MAIN -->|api| GSHEETS
    ANALYZER -->|api| GSHEETS
    
    %% Bot internal
    BOT --> HANDLERS
    HANDLERS --> FSM
    HANDLERS --> FMT
    HANDLERS --> ANALYZER
    HANDLERS --> EVALUATOR
    HANDLERS --> GEOCODER
    
    %% Core dependencies
    ANALYZER --> CONFIG
    EVALUATOR --> CONFIG
    EVALUATOR --> ANALYZER
    GEOCODER --> CONFIG
    
    %% Parser internal
    PARSER_MAIN --> CIAN_P
    PARSER_MAIN --> TORGI_P
    CIAN_P --> DRIVER
    CIAN_P --> PROXY
    
    %% Storage
    PARSER_MAIN --> DEDUP
    ANALYZER --> CACHE
```

## Компоненты Telegram Bot

```mermaid
graph LR
    subgraph "Entry"
        CMD[Commands]
        CB[Callbacks]
        MSG[Messages]
    end
    
    subgraph "Handlers"
        MA[market_analysis.py]
        LE[lot_evaluation.py]
        ADM[admin.py]
    end
    
    subgraph "Services"
        GEO[Geocoder]
        MARKET[MarketAnalyzer]
        EVAL[LotEvaluator]
        FMT[Formatter]
    end
    
    subgraph "Output"
        REPLY[Reply Messages]
        KB[Keyboards]
    end
    
    CMD --> MA
    CMD --> LE
    CMD --> ADM
    
    CB --> MA
    CB --> LE
    CB --> ADM
    
    MSG --> MA
    MSG --> LE
    
    MA --> GEO
    MA --> MARKET
    MA --> FMT
    
    LE --> GEO
    LE --> EVAL
    LE --> FMT
    
    FMT --> REPLY
    MA --> KB
    LE --> KB
    ADM --> KB
```

## Компоненты Parser

```mermaid
graph TB
    subgraph "Scheduler"
        SCHED[scheduler_v2.py]
        CRON[Cron Jobs]
    end
    
    subgraph "Parser Core"
        MAIN[main_v2.py]
        TAB[tab_based_parser]
        THREAD[threaded_parser]
    end
    
    subgraph "Sources"
        CIAN[CianParser]
        TORGI[TorgiParser]
    end
    
    subgraph "Processing"
        ADDR[AddressParser]
        GEO[GeoUtils]
        GPT[GPTClassifier]
        DIST[LotDistrict]
    end
    
    subgraph "Infrastructure"
        DRIVER[DriverPool]
        PROXY[ProxyPool]
        RETRY[RetryLogic]
    end
    
    subgraph "Output"
        SHEETS[GoogleSheets]
        DEDUP[DeduplicationDB]
        NOTIFY[BotNotify]
    end
    
    SCHED --> MAIN
    CRON --> SCHED
    
    MAIN --> TAB
    MAIN --> THREAD
    TAB --> CIAN
    TAB --> TORGI
    
    CIAN --> ADDR
    CIAN --> GEO
    CIAN --> GPT
    TORGI --> DIST
    
    CIAN --> DRIVER
    CIAN --> PROXY
    CIAN --> RETRY
    
    MAIN --> SHEETS
    MAIN --> DEDUP
    MAIN --> NOTIFY
```

## Компоненты Core

```mermaid
graph TB
    subgraph "Configuration"
        CONFIG[Config]
        FLAGS[FeatureFlags]
        ENV[Environment]
    end
    
    subgraph "Geocoding"
        GEO[GeocoderService]
        YANDEX[YandexGeocoder]
        OSM[OSMGeocoder]
        CACHE_G[GeoCache]
    end
    
    subgraph "Analysis"
        MARKET[MarketAnalyzer]
        EVAL[LotEvaluator]
        SHEETS[GoogleSheetsClient]
    end
    
    subgraph "Models"
        OFFER[Offer]
        RESULT_M[MarketAnalysisResult]
        RESULT_E[LotEvaluationResult]
        GEO_R[GeocodingResult]
    end
    
    CONFIG --> FLAGS
    ENV --> CONFIG
    
    GEO --> YANDEX
    GEO --> OSM
    GEO --> CACHE_G
    
    MARKET --> GEO
    MARKET --> SHEETS
    MARKET --> CONFIG
    
    EVAL --> MARKET
    EVAL --> CONFIG
    
    MARKET --> RESULT_M
    EVAL --> RESULT_E
    GEO --> GEO_R
    SHEETS --> OFFER
```

## Поток данных

```mermaid
flowchart LR
    subgraph "Sources"
        S1[CIAN]
        S2[Torgi]
    end
    
    subgraph "Ingestion"
        P[Parser]
        D[Dedup]
    end
    
    subgraph "Storage"
        GS[Google Sheets]
        C[Cache]
    end
    
    subgraph "Processing"
        A[Analyzer]
        E[Evaluator]
    end
    
    subgraph "Delivery"
        B[Bot]
        U[User]
    end
    
    S1 --> P
    S2 --> P
    P --> D
    D --> GS
    GS --> C
    C --> A
    A --> E
    A --> B
    E --> B
    B --> U
```

## Зависимости между модулями

```mermaid
graph BT
    subgraph "Level 0 - External"
        TELEGRAM[Telegram API]
        YANDEX[Yandex API]
        GOOGLE[Google API]
    end
    
    subgraph "Level 1 - Infrastructure"
        CONFIG[core/config]
        FLAGS[core/feature_flags]
        MODELS[core/models]
    end
    
    subgraph "Level 2 - Services"
        GEO[core/geocoder]
        SHEETS[parser/google_sheets]
        DEDUP[core/deduplication_db]
    end
    
    subgraph "Level 3 - Business Logic"
        MARKET[core/market_analyzer]
        EVAL[core/lot_evaluator]
        PARSER[parser/main_v2]
    end
    
    subgraph "Level 4 - Presentation"
        HANDLERS[bot/handlers]
        BOT[bot/telegram_bot]
    end
    
    CONFIG --> FLAGS
    GEO --> CONFIG
    GEO --> YANDEX
    SHEETS --> CONFIG
    SHEETS --> GOOGLE
    DEDUP --> CONFIG
    
    MARKET --> GEO
    MARKET --> SHEETS
    MARKET --> CONFIG
    EVAL --> MARKET
    EVAL --> CONFIG
    PARSER --> SHEETS
    PARSER --> DEDUP
    
    HANDLERS --> MARKET
    HANDLERS --> EVAL
    HANDLERS --> GEO
    HANDLERS --> CONFIG
    BOT --> HANDLERS
    BOT --> TELEGRAM
```
