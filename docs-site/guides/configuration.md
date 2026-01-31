# Конфигурация

Руководство по настройке проекта.

## Файлы конфигурации

| Файл | Описание | В git |
|------|----------|-------|
| `config.yaml` | Основной конфиг | ❌ |
| `config.yaml.example` | Шаблон конфига | ✅ |
| `.env` | Переменные окружения | ❌ |
| `.env.example` | Шаблон .env | ✅ |

## config.yaml

### Структура

```yaml
# =====================================
# Commercial Real Estate Analysis Bot
# =====================================

# --- Настройки анализа ---
advantage_price_threshold: -30    # Порог выгодной цены (%)
area_search_radius: 2             # Радиус поиска аналогов (км)
daily_check_enabled: true         # Ежедневная проверка
gpt_analysis_enabled: true        # GPT-классификация
market_deviation_threshold: -15   # Отклонение от рынка (%)
market_yield_threshold: 10        # Порог доходности (%)
min_capitalization_threshold: 500000
search_area_granularity: "район"

# --- Telegram Bot ---
telegram_bot_token: YOUR_PRODUCTION_TOKEN
test_bot_token: YOUR_TEST_TOKEN
telegram_group_id: -100XXXXXXXXXX
telegram_notifications_enabled: true

# --- Администраторы ---
admin_user_ids:
  - 764315256

# --- E2E тестирование ---
telegram_api_id: YOUR_API_ID
telegram_api_hash: YOUR_API_HASH

# --- Производительность ---
bot_max_concurrent_requests: 5
bot_rate_limit_delay: 0.5
bot_request_timeout: 15
bot_polling_timeout: 20
bot_retry_attempts: 3
```

### Параметры анализа

| Параметр | Описание | Default |
|----------|----------|---------|
| `advantage_price_threshold` | Порог выгодной цены (%) | -30 |
| `area_search_radius` | Радиус поиска аналогов (км) | 2 |
| `market_yield_threshold` | Минимальная доходность (%) | 10 |
| `min_capitalization_threshold` | Минимальная капитализация | 500000 |

### Параметры бота

| Параметр | Описание | Default |
|----------|----------|---------|
| `telegram_bot_token` | Production токен | - |
| `test_bot_token` | Тестовый токен | - |
| `telegram_group_id` | ID группы для уведомлений | - |
| `admin_user_ids` | Список ID админов | [] |

## Environment Variables

### Приоритет

```
ENV variable > config.yaml > default
```

### Основные переменные

```bash
# Telegram Bot
export TELEGRAM_BOT_TOKEN="your_bot_token_here"
export TEST_BOT_TOKEN="your_test_bot_token_here"

# GPT Tunnel
export GPT_TUNNEL_API_KEY="your_gpt_tunnel_key"

# Yandex Geocoder
export YANDEX_GEOCODER_API_KEY="your_yandex_key"

# Feature Flags
export PARSER_ENABLED=true
export GPT_ENABLED=true
export PRIVATE_CHAT_MODE=false
export TEST_MODE=false

# Admin
export ADMIN_IDS="123456789"
```

### .env файл

```bash
# .env
TELEGRAM_BOT_TOKEN=your_bot_token_here
TEST_BOT_TOKEN=your_test_bot_token_here
GPT_TUNNEL_API_KEY=your_gpt_tunnel_key
YANDEX_GEOCODER_API_KEY=your_yandex_key
ADMIN_IDS=123456789
```

## Загрузка конфигурации

### core/config.py

```python
import os
import yaml
from pathlib import Path

def load_config() -> dict:
    """Загрузка конфигурации"""
    config_path = Path(__file__).parent.parent / 'config.yaml'
    
    if config_path.exists():
        with open(config_path, 'r', encoding='utf-8') as f:
            config = yaml.safe_load(f) or {}
    else:
        config = {}
    
    # Override from environment
    if os.getenv('TELEGRAM_BOT_TOKEN'):
        config['telegram_bot_token'] = os.getenv('TELEGRAM_BOT_TOKEN')
    
    return config

CONFIG = load_config()
```

### Динамическое обновление

```python
def update_config(key: str, value: any):
    """Обновить значение в конфиге"""
    CONFIG[key] = value
    
    # Опционально: сохранить в файл
    config_path = Path(__file__).parent.parent / 'config.yaml'
    with open(config_path, 'w', encoding='utf-8') as f:
        yaml.dump(CONFIG, f, allow_unicode=True)
```

## Режимы работы

### Production

```bash
# Стандартный запуск
python run_bot.py
```

### Local Development

```bash
# Запуск с PRIVATE_CHAT_MODE
python run_bot_local.py
```

run_bot_local.py автоматически устанавливает:
- `PRIVATE_CHAT_MODE=true`
- `TEST_MODE=true`
- Использует `test_bot_token`

### Docker

```yaml
# docker-compose.yml
services:
  bot:
    environment:
      - TELEGRAM_BOT_TOKEN=${TELEGRAM_BOT_TOKEN}
      - YANDEX_GEOCODER_API_KEY=${YANDEX_GEOCODER_API_KEY}
```

## Валидация

### Проверка конфигурации

```python
def validate_config(config: dict) -> list[str]:
    """Проверить обязательные параметры"""
    errors = []
    
    required = ['telegram_bot_token']
    for key in required:
        if not config.get(key):
            errors.append(f"Missing required config: {key}")
    
    return errors

# При запуске
errors = validate_config(CONFIG)
if errors:
    for error in errors:
        logger.error(error)
    sys.exit(1)
```

## Секреты

::: danger Никогда не коммитьте
- `config.yaml` (содержит токены)
- `.env` файлы
- `google-auth/` (service account)
- `proxies.txt`
:::

### Безопасное хранение

1. **Локально:** `.env` файл (в .gitignore)
2. **CI/CD:** GitHub Secrets / GitLab Variables
3. **Production:** Docker secrets / Vault

### Пример .gitignore

```gitignore
# Secrets
config.yaml
.env
.env.*
!.env.example

# Google Auth
/google-auth

# Proxies
proxies.txt
```
