# Data Flow диаграммы

Визуализация потоков данных в системе.

## Общий поток данных

```mermaid
flowchart TB
    subgraph "Data Sources"
        CIAN[🏢 CIAN.ru]
        TORGI[📋 torgi.gov.ru]
        USER[👤 User Input]
    end
    
    subgraph "Data Ingestion"
        PARSER[Parser]
        GEOCODER[Geocoder]
    end
    
    subgraph "Data Storage"
        GSHEETS[(Google Sheets)]
        DEDUP[(DeduplicationDB)]
        CACHE[(Cache)]
    end
    
    subgraph "Data Processing"
        ANALYZER[MarketAnalyzer]
        EVALUATOR[LotEvaluator]
    end
    
    subgraph "Data Delivery"
        BOT[Telegram Bot]
        NOTIFY[Notifications]
    end
    
    CIAN -->|parse| PARSER
    TORGI -->|parse| PARSER
    PARSER -->|check| DEDUP
    PARSER -->|write| GSHEETS
    
    USER -->|address| GEOCODER
    GEOCODER -->|coords| ANALYZER
    
    GSHEETS -->|read| CACHE
    CACHE -->|analogs| ANALYZER
    
    ANALYZER -->|market data| EVALUATOR
    ANALYZER -->|results| BOT
    EVALUATOR -->|verdict| BOT
    
    BOT -->|message| USER
    PARSER -->|new offers| NOTIFY
```

## Flow: Анализ рынка (/market)

```mermaid
sequenceDiagram
    participant U as 👤 User
    participant B as 🤖 Bot
    participant G as 🌍 Geocoder
    participant Y as Yandex API
    participant A as 📊 Analyzer
    participant S as 📑 Google Sheets
    
    U->>B: /market
    B->>U: "Введите адрес"
    
    U->>B: "Москва, Тверская 12"
    B->>G: geocode("Москва, Тверская 12")
    G->>Y: HTTP GET /geocode
    Y-->>G: {lat, lon, address}
    G-->>B: GeocodingResult
    
    B->>U: "Подтвердите: Россия, Москва, ул. Тверская, 12"
    U->>B: ✅ Подтвердить
    
    B->>U: "Выберите сегмент"
    U->>B: 🏢 Офис
    
    B->>U: "Введите площадь"
    U->>B: "150"
    
    B->>U: "Тип сделки?"
    U->>B: Аренда
    
    B->>A: analyze(coords, "office", 150, "rent")
    A->>S: get_offers(segment="office", deal_type="rent")
    S-->>A: [Offer1, Offer2, ...]
    A->>A: filter_by_radius(coords, 2km)
    A->>A: filter_by_area(150, ±30%)
    A->>A: calculate_metrics()
    A-->>B: MarketAnalysisResult
    
    B->>U: "📊 Результаты анализа:\n- Медиана: 25,000 ₽/м²\n- Найдено: 8 аналогов"
```

## Flow: Оценка лота (/evaluate)

```mermaid
sequenceDiagram
    participant U as 👤 User
    participant B as 🤖 Bot
    participant G as 🌍 Geocoder
    participant E as 📈 Evaluator
    participant A as 📊 Analyzer
    
    U->>B: /evaluate
    B->>U: "Введите адрес объекта"
    
    U->>B: "Москва, Ленинский 45"
    B->>G: geocode()
    G-->>B: GeocodingResult
    B->>U: "Подтвердите адрес"
    U->>B: ✅
    
    B->>U: "Выберите сегмент"
    U->>B: 🏢 Офис
    
    B->>U: "Введите площадь"
    U->>B: "200"
    
    B->>U: "Введите цену"
    U->>B: "50000000"
    
    B->>U: "Тип сделки?"
    U->>B: Покупка
    
    B->>U: "KPI (по умолчанию)?"
    U->>B: ✅ Стандартные
    
    B->>E: evaluate(lot_params, kpi_params)
    E->>A: analyze(coords, segment, area, "sale")
    A-->>E: MarketAnalysisResult
    
    E->>E: calc_deviation(lot_price, market_median)
    E->>E: calc_yield(lot_price, rent_market)
    E->>E: check_kpi(deviation, yield, payback)
    E-->>B: LotEvaluationResult
    
    alt verdict == "ВЫГОДНО"
        B->>U: "✅ ВЫГОДНО\n- Цена ниже рынка на 15%\n- Доходность 12%"
    else verdict == "НЕ ВЫГОДНО"
        B->>U: "❌ НЕ ВЫГОДНО\n- Цена выше рынка на 20%"
    end
```

## Flow: Парсинг данных

```mermaid
sequenceDiagram
    participant S as ⏰ Scheduler
    participant P as 🔄 Parser
    participant C as 🌐 CIAN
    participant D as 🗃️ DeduplicationDB
    participant G as 📑 Google Sheets
    participant B as 🤖 Bot
    
    S->>P: trigger (every 4h)
    
    loop For each segment/deal_type
        P->>C: fetch_page(segment, deal_type)
        C-->>P: HTML
        P->>P: parse_offers(HTML)
        
        loop For each offer
            P->>D: is_duplicate(offer_id)?
            alt is new
                D-->>P: false
                P->>G: append_row(offer)
                P->>D: mark_seen(offer_id)
                P->>B: notify_new_offer(offer)
            else is duplicate
                D-->>P: true
                P->>P: skip
            end
        end
    end
    
    P->>S: complete
```

## Flow: Геокодирование с кэшем

```mermaid
flowchart TD
    A[Входной адрес] --> B{В кэше?}
    B -->|Да| C[Вернуть из кэша]
    B -->|Нет| D[Yandex Geocoder API]
    D --> E{Успех?}
    E -->|Да| F[Сохранить в кэш]
    F --> G[Вернуть результат]
    E -->|Нет| H[Вернуть ошибку]
```

## Data Model Flow

```mermaid
flowchart LR
    subgraph "Input"
        RAW[Raw HTML/JSON]
    end
    
    subgraph "Parsing"
        PARSE[Parse & Extract]
    end
    
    subgraph "Normalization"
        OFFER[Offer DataClass]
        GEO[GeocodingResult]
    end
    
    subgraph "Analysis"
        MARKET[MarketAnalysisResult]
        EVAL[LotEvaluationResult]
    end
    
    subgraph "Presentation"
        MSG[Formatted Message]
    end
    
    RAW --> PARSE
    PARSE --> OFFER
    PARSE --> GEO
    OFFER --> MARKET
    GEO --> MARKET
    MARKET --> EVAL
    MARKET --> MSG
    EVAL --> MSG
```

## Трансформация данных

### Offer

```
Raw CIAN HTML → Parse → Offer DataClass → Google Sheets Row
```

```python
# Input: HTML element
<div class="offer">
    <a href="/sale/commercial/123456/">Офис 150 м²</a>
    <span class="price">45 000 000 ₽</span>
    <span class="address">Москва, ул. Тверская, 12</span>
</div>

# Output: Offer
Offer(
    id="123456",
    title="Офис 150 м²",
    address="Москва, ул. Тверская, 12",
    area=150.0,
    price=45000000.0,
    price_per_sqm=300000.0,
    url="https://cian.ru/sale/commercial/123456/",
    type="sale",
    segment="office"
)

# Google Sheets Row
["123456", "Офис 150 м²", "Москва, ул. Тверская, 12", 150, 45000000, 300000, "office", "sale", "https://cian.ru/...", 55.7648, 37.6063, "Тверской", "cian", "2026-01-29"]
```

### MarketAnalysisResult

```
[Offer1, Offer2, ...] → Filter & Calculate → MarketAnalysisResult → Formatted Message
```

```python
# Input: filtered offers
offers = [
    Offer(price_per_sqm=280000),
    Offer(price_per_sqm=300000),
    Offer(price_per_sqm=320000),
]

# Output: MarketAnalysisResult
MarketAnalysisResult(
    success=True,
    analogs=offers,
    median_price_per_sqm=300000,
    min_price_per_sqm=280000,
    max_price_per_sqm=320000,
)

# Formatted message
"""
📊 Результаты анализа рынка

📍 Адрес: Москва, ул. Тверская, 12
🏢 Сегмент: Офис
📐 Площадь: 150 м²

📈 Медианная цена: 300,000 ₽/м²
📉 Мин. цена: 280,000 ₽/м²
📈 Макс. цена: 320,000 ₽/м²

🔍 Найдено аналогов: 3
"""
```
