# Core бизнес-логика

Основные компоненты бизнес-логики проекта.

## Обзор

Core модуль содержит:
- **MarketAnalyzer** — анализ рынка и поиск аналогов
- **LotEvaluator** — оценка инвестиционной привлекательности
- **GeocoderService** — геокодирование адресов
- **Config** — конфигурация системы
- **FeatureFlags** — управление функциями

## Структура

```
core/
├── __init__.py
├── config.py           # Конфигурация
├── feature_flags.py    # Feature flags
├── geocoder.py         # Геокодирование
├── market_analyzer.py  # Анализ рынка
├── lot_evaluator.py    # Оценка лотов
├── models.py           # Dataclass модели
├── database.py         # База данных
├── deduplication_db.py # Дедупликация
├── healthcheck.py      # Health checks
└── gpt_tunnel_client.py # GPT API
```

## MarketAnalyzer

Анализирует рынок и находит аналоги по параметрам.

```python
@dataclass
class MarketAnalysisResult:
    """Результат анализа рынка"""
    success: bool
    analogs: List[Offer]
    median_price_per_sqm: float
    min_price_per_sqm: float
    max_price_per_sqm: float
    address: str
    segment: str
    area: float
    deal_type: str
    error_message: str = ""

class MarketAnalyzer:
    """Анализатор рынка коммерческой недвижимости"""
    
    async def analyze(
        self,
        address: str,
        segment: str,
        area: float,
        deal_type: str,
        search_radius: float = 2.0
    ) -> MarketAnalysisResult:
        """
        Анализ рынка по параметрам.
        
        1. Геокодирование адреса
        2. Поиск аналогов в радиусе
        3. Фильтрация по сегменту и площади
        4. Расчёт метрик (медиана, мин, макс)
        """
        pass
```

### Алгоритм поиска аналогов

```mermaid
flowchart TD
    A[Входные параметры] --> B[Геокодирование]
    B --> C{Адрес найден?}
    C -->|Нет| D[Ошибка]
    C -->|Да| E[Поиск в Google Sheets]
    E --> F[Фильтрация по радиусу]
    F --> G[Фильтрация по сегменту]
    G --> H[Фильтрация по площади ±30%]
    H --> I[Расчёт метрик]
    I --> J[MarketAnalysisResult]
```

## LotEvaluator

Оценивает инвестиционную привлекательность лота.

```python
@dataclass
class LotEvaluationResult:
    """Результат оценки лота"""
    success: bool
    verdict: str              # "ВЫГОДНО" / "НЕ ВЫГОДНО" / "ТРЕБУЕТ АНАЛИЗА"
    market_deviation: float   # Отклонение от рынка (%)
    estimated_yield: float    # Расчётная доходность (%)
    payback_years: float      # Срок окупаемости (лет)
    kpi_results: Dict[str, bool]  # Результаты по KPI
    recommendation: str       # Текстовая рекомендация
    analogs_count: int
    error_message: str = ""

class LotEvaluator:
    """Оценщик инвестиционных лотов"""
    
    async def evaluate(
        self,
        address: str,
        segment: str,
        area: float,
        price: float,
        deal_type: str,
        kpi_params: Optional[KPIParams] = None
    ) -> LotEvaluationResult:
        """
        Оценка лота по KPI.
        
        KPI по умолчанию (из ТЗ):
        - Минимальная доходность: 10%
        - Максимальный срок окупаемости: 10 лет
        - Минимальная рентабельность: 15%
        """
        pass
```

### KPI параметры

```python
@dataclass
class KPIParams:
    """Параметры KPI для оценки"""
    min_yield: float = 10.0           # Мин. доходность (%)
    max_payback_years: float = 10.0   # Макс. срок окупаемости
    min_profitability: float = 15.0   # Мин. рентабельность (%)
```

### Алгоритм оценки

```mermaid
flowchart TD
    A[Лот: адрес, площадь, цена] --> B[MarketAnalyzer.analyze]
    B --> C{Аналоги найдены?}
    C -->|Нет| D[Нет данных]
    C -->|Да| E[Медианная цена рынка]
    E --> F[Отклонение от рынка]
    F --> G[Расчёт доходности]
    G --> H[Расчёт окупаемости]
    H --> I{Все KPI пройдены?}
    I -->|Да| J[✅ ВЫГОДНО]
    I -->|Нет| K{Критичные KPI?}
    K -->|Да| L[❌ НЕ ВЫГОДНО]
    K -->|Нет| M[⚠️ ТРЕБУЕТ АНАЛИЗА]
```

## GeocoderService

Геокодирование адресов через Yandex API.

```python
@dataclass
class GeocodingResult:
    """Результат геокодирования"""
    success: bool
    normalized_address: str = ""
    latitude: float = 0.0
    longitude: float = 0.0
    district: str = ""
    city: str = ""
    source: str = ""  # "yandex" / "osm"
    error_message: str = ""

class GeocoderService:
    """Сервис геокодирования"""
    
    def __init__(self):
        self._yandex_api_key = CONFIG.get('yandex_geocoder_api_key')
        self._cache: Dict[str, GeocodingResult] = {}
    
    async def geocode(self, address: str) -> GeocodingResult:
        """
        Геокодирование через Yandex API.
        Результаты кэшируются.
        """
        pass
```

## Config

Централизованная конфигурация.

```python
class Config:
    """Конфигурация системы"""
    
    def __init__(self, config_path: str = "config.yaml"):
        self._config = self._load_config(config_path)
    
    def get(self, key: str, default: Any = None) -> Any:
        """Получить значение конфига с поддержкой ENV"""
        # Приоритет: ENV > config.yaml > default
        env_key = key.upper()
        return os.environ.get(env_key) or self._config.get(key, default)

# Глобальный экземпляр
CONFIG = Config()
```

### Основные параметры

| Параметр | Описание | Default |
|----------|----------|---------|
| `advantage_price_threshold` | Порог выгодной цены (%) | -30 |
| `area_search_radius` | Радиус поиска аналогов (км) | 2 |
| `market_yield_threshold` | Порог доходности (%) | 10 |
| `yandex_geocoder_api_key` | API ключ Yandex Geocoder | - |

## FeatureFlags

Управление функциями через флаги.

```python
class FeatureFlags:
    """Feature flags для управления функциями"""
    
    @property
    def parser_enabled(self) -> bool:
        return self._get_flag('PARSER_ENABLED', True)
    
    @property
    def gpt_enabled(self) -> bool:
        return self._get_flag('GPT_ENABLED', True)
    
    @property
    def private_chat_mode(self) -> bool:
        return self._get_flag('PRIVATE_CHAT_MODE', False)
    
    @property
    def test_mode(self) -> bool:
        return self._get_flag('TEST_MODE', False)

# Глобальный экземпляр
FLAGS = FeatureFlags()
```

## Models

Dataclass модели данных.

```python
@dataclass
class Offer:
    """Объект недвижимости"""
    id: str
    title: str
    address: str
    area: float
    price: float
    url: str
    type: str              # sale / rent
    lot_uuid: str
    district: str = ""
    distance_to_lot: float = 0.0
    price_per_sqm: float = 0.0

@dataclass
class AnalogSearchParams:
    """Параметры поиска аналогов"""
    latitude: float
    longitude: float
    segment: str
    area: float
    deal_type: str
    radius_km: float = 2.0
    area_tolerance: float = 0.3  # ±30%
```
