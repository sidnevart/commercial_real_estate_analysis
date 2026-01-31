# Парсер данных

Архитектура парсера для сбора данных с CIAN и торговых площадок.

## Обзор

Парсер собирает данные об объектах коммерческой недвижимости из:
- **CIAN.ru** — объявления о продаже и аренде
- **Торговые площадки** — лоты с torgi.gov.ru

## Архитектура

```mermaid
graph TB
    subgraph "Scheduler"
        SCH[scheduler_v2.py]
    end
    
    subgraph "Parser Core"
        MAIN[main_v2.py]
        TAB[tab_based_parser.py]
        THREAD[threaded_parser.py]
    end
    
    subgraph "Sources"
        CIAN[cian_parser_v2.py]
        TORGI[torgi_async.py]
    end
    
    subgraph "Processing"
        ADDR[address_parser.py]
        GEO[geo_utils.py]
        GPT[gpt_classifier.py]
        DIST[lot_district.py]
    end
    
    subgraph "Output"
        SHEETS[google_sheets.py]
        CACHE[offers_cache.py]
        DEDUP[deduplication_db.py]
    end
    
    subgraph "Infrastructure"
        DRIVER[driver_pool.py]
        PROXY[proxy_pool.py]
        RETRY[retry.py]
    end
    
    SCH --> MAIN
    MAIN --> TAB
    MAIN --> THREAD
    TAB --> CIAN
    TAB --> TORGI
    
    CIAN --> ADDR
    CIAN --> GEO
    CIAN --> GPT
    
    MAIN --> SHEETS
    MAIN --> CACHE
    MAIN --> DEDUP
    
    CIAN --> DRIVER
    CIAN --> PROXY
    CIAN --> RETRY
```

## Структура файлов

```
parser/
├── __init__.py
├── main_v2.py           # Основной entry point
├── scheduler_v2.py      # Планировщик задач
├── cian_parser_v2.py    # Парсер CIAN
├── torgi_async.py       # Парсер торговых площадок
├── tab_based_parser.py  # Tab-based стратегия
├── threaded_parser.py   # Многопоточный парсер
├── address_parser.py    # Парсинг адресов
├── geo_utils.py         # Геолокация
├── gpt_classifier.py    # GPT классификация
├── lot_district.py      # Определение района
├── google_sheets.py     # Запись в Google Sheets
├── offers_cache.py      # Кэш предложений
├── driver_pool.py       # Пул Selenium драйверов
├── proxy_pool.py        # Пул прокси
├── proxy_rotator.py     # Ротация прокси
├── retry.py             # Retry логика
├── cache_utils.py       # Утилиты кэширования
└── config.py            # Конфигурация парсера
```

## CIAN Parser

### Стратегия парсинга

```python
class CianParser:
    """Парсер объявлений с CIAN"""
    
    async def parse_offers(
        self,
        deal_type: str,      # sale / rent
        segment: str,        # office / retail / warehouse
        region: str = "moscow"
    ) -> List[Offer]:
        """
        Парсинг объявлений по параметрам.
        
        1. Формирует URL поиска
        2. Загружает страницу через Selenium
        3. Парсит HTML через BeautifulSoup
        4. Нормализует данные
        5. Проверяет дедупликацию
        """
        pass
```

### Anti-bot защита

```python
# driver_pool.py
def create_driver() -> webdriver.Chrome:
    """Создание драйвера с anti-detection"""
    options = uc.ChromeOptions()
    options.add_argument('--disable-blink-features=AutomationControlled')
    options.add_argument('--no-sandbox')
    options.add_argument('--disable-dev-shm-usage')
    
    # Random user agent
    options.add_argument(f'--user-agent={get_random_user_agent()}')
    
    driver = uc.Chrome(options=options)
    return driver
```

### Proxy Rotation

```python
# proxy_rotator.py
class ProxyRotator:
    """Ротация прокси для обхода блокировок"""
    
    def __init__(self, proxies_file: str = "proxies.txt"):
        self.proxies = self._load_proxies(proxies_file)
        self.current_index = 0
    
    def get_next(self) -> str:
        """Получить следующий прокси"""
        proxy = self.proxies[self.current_index]
        self.current_index = (self.current_index + 1) % len(self.proxies)
        return proxy
```

## Google Sheets Integration

```python
# google_sheets.py
class GoogleSheetsWriter:
    """Запись данных в Google Sheets"""
    
    def __init__(self, credentials_file: str):
        self.creds = service_account.Credentials.from_service_account_file(
            credentials_file,
            scopes=['https://www.googleapis.com/auth/spreadsheets']
        )
        self.service = build('sheets', 'v4', credentials=self.creds)
    
    async def write_offers(
        self,
        spreadsheet_id: str,
        sheet_name: str,
        offers: List[Offer]
    ):
        """Записать предложения в таблицу"""
        values = [offer.to_row() for offer in offers]
        
        self.service.spreadsheets().values().append(
            spreadsheetId=spreadsheet_id,
            range=f"{sheet_name}!A:Z",
            valueInputOption='USER_ENTERED',
            body={'values': values}
        ).execute()
```

## Deduplication

```python
# deduplication_db.py
class DeduplicationDB:
    """База дедупликации для избежания повторных записей"""
    
    def __init__(self, db_path: str = "data/dedup.db"):
        self.conn = sqlite3.connect(db_path)
        self._init_db()
    
    def is_duplicate(self, offer_id: str, source: str) -> bool:
        """Проверить, был ли объект уже обработан"""
        cursor = self.conn.execute(
            "SELECT 1 FROM seen_offers WHERE offer_id = ? AND source = ?",
            (offer_id, source)
        )
        return cursor.fetchone() is not None
    
    def mark_seen(self, offer_id: str, source: str):
        """Отметить объект как обработанный"""
        self.conn.execute(
            "INSERT OR IGNORE INTO seen_offers (offer_id, source, seen_at) VALUES (?, ?, ?)",
            (offer_id, source, datetime.now().isoformat())
        )
        self.conn.commit()
```

## Scheduler

```python
# scheduler_v2.py
class ParserScheduler:
    """Планировщик задач парсинга"""
    
    def __init__(self):
        self.scheduler = AsyncIOScheduler()
    
    def start(self):
        # Парсинг CIAN каждые 4 часа
        self.scheduler.add_job(
            self.parse_cian,
            'interval',
            hours=4
        )
        
        # Парсинг торгов раз в день
        self.scheduler.add_job(
            self.parse_torgi,
            'cron',
            hour=9,
            minute=0
        )
        
        self.scheduler.start()
```

## Retry Logic

```python
# retry.py
def with_retry(max_attempts: int = 3, delay: float = 1.0):
    """Декоратор для retry логики"""
    def decorator(func):
        @functools.wraps(func)
        async def wrapper(*args, **kwargs):
            last_exception = None
            for attempt in range(max_attempts):
                try:
                    return await func(*args, **kwargs)
                except Exception as e:
                    last_exception = e
                    logger.warning(f"Attempt {attempt + 1} failed: {e}")
                    await asyncio.sleep(delay * (attempt + 1))
            raise last_exception
        return wrapper
    return decorator
```

## Запуск парсера

```bash
# Разовый запуск
python run_parser.py

# По расписанию
python -m parser.scheduler_v2

# С конкретными параметрами
python -c "
from parser.cian_parser_v2 import CianParser
import asyncio

async def main():
    parser = CianParser()
    offers = await parser.parse_offers('sale', 'office', 'moscow')
    print(f'Found {len(offers)} offers')

asyncio.run(main())
"
```
