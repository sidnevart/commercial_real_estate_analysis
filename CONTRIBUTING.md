# Contributing Guide

Руководство для разработчиков проекта Commercial Real Estate Analysis.

## 🚀 Быстрый старт

### 1. Настройка окружения

```bash
# Клонирование
git clone <repo_url>
cd commercial_real_estate_analysis

# Создание venv
python3 -m venv ci-venv
source ci-venv/bin/activate

# Установка зависимостей
pip install -r requirements.txt
```

### 2. Настройка конфигурации

```bash
# Копирование примера конфига
cp config.yaml.example config.yaml

# Настройка .env
cp .env.example .env
# Заполните TELEGRAM_BOT_TOKEN и YANDEX_GEOCODER_API_KEY
```

### 3. Запуск тестов

```bash
# Все тесты
./ci-venv/bin/python3 -m pytest tests/ --ignore=tests/test_main_v2_e2e.py -v

# Только handlers
./ci-venv/bin/python3 -m pytest tests/test_handlers_*.py -v

# С покрытием
./ci-venv/bin/python3 -m pytest tests/test_handlers_*.py --cov=bot/handlers --cov-report=term-missing
```

### 4. Локальное тестирование бота

```bash
# В режиме приватного чата (не публикует в группу)
python run_bot_local.py
```

## 📁 Структура проекта

```
├── bot/                    # Telegram бот
│   ├── handlers/           # FSM-хэндлеры команд
│   │   ├── admin.py        # /admin - панель администратора
│   │   ├── lot_evaluation.py  # /evaluate - оценка лота
│   │   └── market_analysis.py # /market - анализ рынка
│   ├── telegram_bot.py     # Главный класс бота
│   └── bot_service.py      # Сервис запуска
│
├── core/                   # Бизнес-логика
│   ├── config.py           # Конфигурация
│   ├── feature_flags.py    # Feature flags
│   ├── geocoder.py         # Геокодирование
│   ├── lot_evaluator.py    # Оценка лотов
│   └── market_analyzer.py  # Анализ рынка
│
├── parser/                 # Парсер данных
│   ├── main_v2.py          # Главный скрипт
│   ├── cian_parser_v2.py   # Парсер CIAN
│   └── torgi_async.py      # Парсер торгов
│
├── tests/                  # Тесты
│   ├── conftest.py         # Pytest фикстуры
│   ├── test_handlers_*.py  # Тесты хэндлеров
│   └── test_*.py           # Unit-тесты
│
├── .claude/                # AI-инфраструктура
│   ├── CLAUDE.md           # Контекст для AI
│   ├── skills/             # Навыки агента
│   ├── hooks/              # Хуки
│   └── commands/           # Команды
│
└── docs/                   # Документация
```

## 🧪 Тестирование

### Типы тестов

| Тип | Файлы | Описание |
|-----|-------|----------|
| Unit | `tests/test_*.py` | Тесты бизнес-логики |
| Handler | `tests/test_handlers_*.py` | Тесты FSM-хэндлеров |
| E2E | `tests/test_main_v2_e2e.py` | End-to-end тесты |

### Написание тестов для хэндлеров

```python
import pytest
from unittest.mock import patch, AsyncMock

from bot.handlers.market_analysis import cmd_market

class TestMarketCommand:
    @pytest.mark.asyncio
    async def test_market_start_command(self, mock_message, mock_fsm_context):
        """Команда /market должна установить состояние"""
        # Arrange
        mock_message.text = "/market"
        
        # Act
        await cmd_market(mock_message, mock_fsm_context)
        
        # Assert
        mock_fsm_context.clear.assert_called_once()
        mock_fsm_context.set_state.assert_called_once()
```

### Фикстуры (tests/conftest.py)

- `mock_message` - мок Message
- `mock_callback_query` - мок CallbackQuery
- `mock_fsm_context` - мок FSMContext
- `mock_config` - мок конфигурации
- `mock_feature_flags` - мок feature flags

## 🔧 Команды бота

| Команда | Описание | Handler |
|---------|----------|---------|
| `/start` | Приветствие | telegram_bot.py |
| `/market` | Анализ рынка | market_analysis.py |
| `/evaluate` | Оценка лота | lot_evaluation.py |
| `/admin` | Админ-панель | admin.py |
| `/cancel` | Отмена операции | все хэндлеры |

## 🚦 Feature Flags

```python
from core.feature_flags import feature_flags

# Проверка флага
if feature_flags.parser_enabled:
    run_parser()

# Переключение
from core.feature_flags import toggle_parser
toggle_parser()

# Перезагрузка из конфига
feature_flags.reload()
```

### Доступные флаги

| Флаг | Описание | Default |
|------|----------|---------|
| `parser_enabled` | Включить парсер | True |
| `scheduler_enabled` | Планировщик | True |
| `gpt_enabled` | GPT-классификатор | True |
| `local_mode` | Локальный режим | False |
| `private_chat_mode` | Тест в приватном чате | False |
| `test_mode` | Тестовый режим | False |

## 📝 Code Style

### Python
- Black для форматирования
- isort для импортов
- Type hints обязательны для публичных методов

### Commits
```
feat: добавлена команда /market
fix: исправлен расчёт доходности
test: добавлены тесты для admin handler
docs: обновлён README
refactor: вынесены fixtures в conftest
```

## 🔒 Безопасность

1. **Никогда не коммитьте:**
   - `config.yaml` (содержит токены)
   - `.env` файлы
   - `google-auth/` (service account)
   - `proxies.txt`

2. **Используйте переменные окружения:**
   ```bash
   export TELEGRAM_BOT_TOKEN="..."
   export YANDEX_GEOCODER_API_KEY="..."
   ```

## 🐛 Отладка

### Логирование
```python
import logging
logger = logging.getLogger(__name__)

logger.debug("Подробности")
logger.info("Информация")
logger.warning("Предупреждение")
logger.error("Ошибка")
```

### Проверка состояния бота
```bash
# Подписчики
python check_bot_subscribers.py

# Данные бота
python check_bot_data.py

# Google Sheets
python diagnose_sheets.py
```

## 📊 Покрытие тестами

Текущее покрытие handlers:
- `market_analysis.py` — 98%
- `admin.py` — 85%
- `lot_evaluation.py` — 75%
- **Общее: 84%**

Цель: **95%**

## 🔄 CI/CD

### Локальный запуск проверок
```bash
# Тесты
./ci-venv/bin/python3 -m pytest tests/ --ignore=tests/test_main_v2_e2e.py

# Линтер (если установлен)
flake8 bot/ core/ parser/

# Типизация (если установлен)
mypy bot/ core/
```

## 📚 Документация

- [CLAUDE.md](CLAUDE.md) — контекст для AI-агента
- [DEPLOY.md](DEPLOY.md) — инструкция деплоя
- [docs/architecture.md](docs/architecture.md) — архитектура
- [docs/api_flows.md](docs/api_flows.md) — API flows
