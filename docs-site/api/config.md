# Config API

Модуль конфигурации системы.

## Обзор

`core/config.py` предоставляет централизованный доступ к конфигурации.

## Источники конфигурации

Приоритет (от высшего к низшему):
1. **Environment Variables** — для секретов в production
2. **config.yaml** — основная конфигурация
3. **Default values** — значения по умолчанию

```python
# Приоритет
value = os.environ.get(key) or config_yaml.get(key) or default
```

## Использование

```python
from core.config import CONFIG

# Получение значения
token = CONFIG.get('telegram_bot_token')
radius = CONFIG.get('area_search_radius', 2.0)

# Проверка наличия
if CONFIG.get('yandex_geocoder_api_key'):
    # Use Yandex
```

## API

### Config Class

```python
class Config:
    """Централизованная конфигурация"""
    
    def __init__(self, config_path: str = "config.yaml"):
        self._config = self._load_config(config_path)
    
    def get(self, key: str, default: Any = None) -> Any:
        """
        Получить значение конфигурации.
        
        Args:
            key: Ключ конфигурации
            default: Значение по умолчанию
            
        Returns:
            Значение из ENV, config.yaml или default
        """
        # Проверяем ENV (ключ в UPPER_CASE)
        env_key = key.upper()
        env_value = os.environ.get(env_key)
        if env_value is not None:
            return self._parse_value(env_value)
        
        # Проверяем config.yaml
        if key in self._config:
            return self._config[key]
        
        return default
    
    def _parse_value(self, value: str) -> Any:
        """Парсинг строкового значения из ENV"""
        # Boolean
        if value.lower() in ('true', 'false'):
            return value.lower() == 'true'
        # Integer
        if value.isdigit():
            return int(value)
        # Float
        try:
            return float(value)
        except ValueError:
            pass
        # List (comma-separated)
        if ',' in value:
            return [v.strip() for v in value.split(',')]
        return value
    
    def _load_config(self, path: str) -> dict:
        """Загрузка config.yaml"""
        if not Path(path).exists():
            logger.warning(f"Config file not found: {path}")
            return {}
        
        with open(path, 'r', encoding='utf-8') as f:
            return yaml.safe_load(f) or {}

# Глобальный экземпляр
CONFIG = Config()
```

## Параметры

### Telegram Bot

| Ключ | ENV | Описание | Default |
|------|-----|----------|---------|
| `telegram_bot_token` | `TELEGRAM_BOT_TOKEN` | Production токен | - |
| `test_bot_token` | `TEST_BOT_TOKEN` | Тестовый токен | - |
| `telegram_group_id` | `TELEGRAM_GROUP_ID` | ID группы уведомлений | - |
| `admin_user_ids` | `ADMIN_IDS` | Список ID админов | [] |

### Yandex Geocoder

| Ключ | ENV | Описание | Default |
|------|-----|----------|---------|
| `yandex_geocoder_api_key` | `YANDEX_GEOCODER_API_KEY` | API ключ | - |

### Анализ рынка

| Ключ | ENV | Описание | Default |
|------|-----|----------|---------|
| `area_search_radius` | `AREA_SEARCH_RADIUS` | Радиус поиска (км) | 2.0 |
| `advantage_price_threshold` | - | Порог выгодной цены (%) | -30 |
| `market_yield_threshold` | - | Порог доходности (%) | 10 |
| `market_deviation_threshold` | - | Порог отклонения (%) | -15 |

### E2E тестирование

| Ключ | ENV | Описание |
|------|-----|----------|
| `telegram_api_id` | `TELEGRAM_API_ID` | Telegram API ID |
| `telegram_api_hash` | `TELEGRAM_API_HASH` | Telegram API Hash |

### Производительность

| Ключ | Описание | Default |
|------|----------|---------|
| `bot_max_concurrent_requests` | Макс. параллельных запросов | 5 |
| `bot_rate_limit_delay` | Задержка между запросами (сек) | 0.5 |
| `bot_request_timeout` | Таймаут запроса (сек) | 15 |
| `bot_polling_timeout` | Таймаут polling (сек) | 20 |

## config.yaml

```yaml
# =====================================
# Commercial Real Estate Analysis Bot
# =====================================

# --- Настройки анализа ---
advantage_price_threshold: -30
area_search_radius: 2
market_yield_threshold: 10
min_capitalization_threshold: 500000

# --- Telegram Bot ---
telegram_bot_token: YOUR_PRODUCTION_TOKEN
test_bot_token: YOUR_TEST_TOKEN
telegram_group_id: -100XXXXXXXXXX
telegram_notifications_enabled: true

# --- Администраторы ---
admin_user_ids:
  - 764315256

# --- Yandex Geocoder ---
yandex_geocoder_api_key: YOUR_API_KEY

# --- E2E тестирование ---
telegram_api_id: YOUR_API_ID
telegram_api_hash: YOUR_API_HASH

# --- Производительность ---
bot_max_concurrent_requests: 5
bot_rate_limit_delay: 0.5
bot_request_timeout: 15
```

## Environment Variables

```bash
# .env файл
TELEGRAM_BOT_TOKEN=your_telegram_bot_token_here
TEST_BOT_TOKEN=your_test_bot_token_here
YANDEX_GEOCODER_API_KEY=your_yandex_api_key_here
GPT_TUNNEL_API_KEY=your_gpt_tunnel_key_here

# Feature Flags
PARSER_ENABLED=true
GPT_ENABLED=true
PRIVATE_CHAT_MODE=false
TEST_MODE=false

# Admin
ADMIN_IDS=123456789
```

## Тесты

```bash
./ci-venv/bin/python3 -m pytest tests/test_config.py -v
```

```python
def test_config_env_priority():
    """ENV имеет приоритет над config.yaml"""
    os.environ['TEST_KEY'] = 'env_value'
    # config.yaml: test_key: yaml_value
    
    assert CONFIG.get('test_key') == 'env_value'

def test_config_default():
    """Default если ключ не найден"""
    assert CONFIG.get('nonexistent', 'default') == 'default'

def test_config_bool_parsing():
    """Парсинг boolean из ENV"""
    os.environ['TEST_BOOL'] = 'true'
    assert CONFIG.get('test_bool') is True
```
