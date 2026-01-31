# База данных

Архитектура хранения данных.

## Обзор

Проект использует несколько механизмов хранения:

| Компонент | Назначение | Технология |
|-----------|------------|------------|
| Google Sheets | Данные об объектах | Google Sheets API |
| DeduplicationDB | Дедупликация | SQLite |
| Cache | Кэш предложений | In-memory / JSON |
| FSM Storage | Состояние диалогов | Memory / Redis |

## Google Sheets

Основное хранилище данных об объектах недвижимости.

### Структура таблицы

| Колонка | Описание | Тип |
|---------|----------|-----|
| ID | Уникальный идентификатор | string |
| Title | Название объекта | string |
| Address | Адрес | string |
| Area | Площадь (м²) | float |
| Price | Цена (₽) | float |
| Price/m² | Цена за м² | float |
| Segment | Сегмент (office/retail) | string |
| Deal Type | Тип сделки (sale/rent) | string |
| URL | Ссылка на объявление | string |
| Latitude | Широта | float |
| Longitude | Долгота | float |
| District | Район | string |
| Source | Источник (cian/torgi) | string |
| Created | Дата добавления | datetime |

### Интеграция

```python
# parser/google_sheets.py
from google.oauth2 import service_account
from googleapiclient.discovery import build

class GoogleSheetsClient:
    def __init__(self, credentials_file: str):
        self.creds = service_account.Credentials.from_service_account_file(
            credentials_file,
            scopes=['https://www.googleapis.com/auth/spreadsheets']
        )
        self.service = build('sheets', 'v4', credentials=self.creds)
    
    def get_offers(
        self,
        spreadsheet_id: str,
        sheet_name: str,
        segment: Optional[str] = None,
        deal_type: Optional[str] = None
    ) -> List[Offer]:
        """Получить предложения из таблицы с фильтрацией"""
        result = self.service.spreadsheets().values().get(
            spreadsheetId=spreadsheet_id,
            range=f"{sheet_name}!A:N"
        ).execute()
        
        rows = result.get('values', [])
        offers = [self._row_to_offer(row) for row in rows[1:]]  # Skip header
        
        # Фильтрация
        if segment:
            offers = [o for o in offers if o.segment == segment]
        if deal_type:
            offers = [o for o in offers if o.type == deal_type]
        
        return offers
```

## DeduplicationDB

SQLite база для отслеживания обработанных объектов.

### Схема

```sql
CREATE TABLE seen_offers (
    offer_id TEXT NOT NULL,
    source TEXT NOT NULL,
    seen_at TEXT NOT NULL,
    PRIMARY KEY (offer_id, source)
);

CREATE INDEX idx_seen_at ON seen_offers(seen_at);
```

### Использование

```python
# core/deduplication_db.py
class DeduplicationDB:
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
    
    def cleanup_old(self, days: int = 30):
        """Удалить записи старше N дней"""
        cutoff = (datetime.now() - timedelta(days=days)).isoformat()
        self.conn.execute(
            "DELETE FROM seen_offers WHERE seen_at < ?",
            (cutoff,)
        )
        self.conn.commit()
```

## Offers Cache

Кэш предложений для быстрого доступа.

```python
# parser/offers_cache.py
class OffersCache:
    """In-memory кэш с персистенцией в JSON"""
    
    def __init__(self, cache_file: str = "data/offers_cache.json"):
        self.cache_file = cache_file
        self._cache: Dict[str, List[Offer]] = {}
        self._load()
    
    def get(self, key: str) -> Optional[List[Offer]]:
        """Получить из кэша"""
        return self._cache.get(key)
    
    def set(self, key: str, offers: List[Offer], ttl_hours: int = 4):
        """Сохранить в кэш"""
        self._cache[key] = {
            'offers': offers,
            'expires_at': datetime.now() + timedelta(hours=ttl_hours)
        }
        self._save()
    
    def _load(self):
        """Загрузить кэш из файла"""
        if Path(self.cache_file).exists():
            with open(self.cache_file) as f:
                data = json.load(f)
                # Удалить просроченные записи
                now = datetime.now()
                self._cache = {
                    k: v for k, v in data.items()
                    if datetime.fromisoformat(v['expires_at']) > now
                }
    
    def _save(self):
        """Сохранить кэш в файл"""
        with open(self.cache_file, 'w') as f:
            json.dump(self._cache, f, default=str)
```

## FSM Storage

Хранение состояния диалогов бота.

### Memory Storage (development)

```python
from aiogram.fsm.storage.memory import MemoryStorage

storage = MemoryStorage()
dp = Dispatcher(storage=storage)
```

### Redis Storage (production)

```python
from aiogram.fsm.storage.redis import RedisStorage

storage = RedisStorage.from_url("redis://localhost:6379/0")
dp = Dispatcher(storage=storage)
```

## Data Flow

```mermaid
flowchart LR
    subgraph "Input"
        CIAN[CIAN.ru]
        TORGI[torgi.gov.ru]
    end
    
    subgraph "Processing"
        PARSER[Parser]
        DEDUP[DeduplicationDB]
    end
    
    subgraph "Storage"
        SHEETS[Google Sheets]
        CACHE[Offers Cache]
    end
    
    subgraph "Output"
        BOT[Telegram Bot]
        ANALYZER[MarketAnalyzer]
    end
    
    CIAN --> PARSER
    TORGI --> PARSER
    PARSER --> DEDUP
    DEDUP -->|New| SHEETS
    DEDUP -->|Duplicate| X[Skip]
    SHEETS --> CACHE
    CACHE --> ANALYZER
    ANALYZER --> BOT
```

## Backup

### Google Sheets

Google Sheets имеет встроенную историю версий и автосохранение.

### SQLite Backup

```bash
# Ручной бэкап
sqlite3 data/dedup.db ".backup 'data/dedup_backup.db'"

# Автоматический бэкап через cron
0 0 * * * cd /app && sqlite3 data/dedup.db ".backup 'data/backups/dedup_$(date +\%Y\%m\%d).db'"
```
