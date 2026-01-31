# Feature Flags API

Модуль управления функциями через флаги.

## Обзор

Feature Flags позволяют включать/выключать функции без изменения кода.

## Флаги

| Флаг | Описание | Default |
|------|----------|---------|
| `PARSER_ENABLED` | Включить парсер | true |
| `GPT_ENABLED` | Включить GPT классификацию | true |
| `PRIVATE_CHAT_MODE` | Только приватные чаты | false |
| `TEST_MODE` | Тестовый режим | false |
| `NOTIFICATIONS_ENABLED` | Уведомления в группу | true |

## Использование

```python
from core.feature_flags import FLAGS

# Проверка флага
if FLAGS.parser_enabled:
    await run_parser()

# Условное выполнение
if FLAGS.private_chat_mode:
    if message.chat.type != 'private':
        return  # Игнорируем групповые чаты
```

## API

### FeatureFlags Class

```python
class FeatureFlags:
    """Feature Flags для управления функциями"""
    
    def _get_flag(self, name: str, default: bool = True) -> bool:
        """
        Получить значение флага.
        
        Приоритет:
        1. Environment variable
        2. Default value
        """
        value = os.environ.get(name, str(default))
        return value.lower() in ('true', '1', 'yes', 'on')
    
    @property
    def parser_enabled(self) -> bool:
        """Парсер данных включен"""
        return self._get_flag('PARSER_ENABLED', True)
    
    @property
    def gpt_enabled(self) -> bool:
        """GPT классификация включена"""
        return self._get_flag('GPT_ENABLED', True)
    
    @property
    def private_chat_mode(self) -> bool:
        """Режим только приватных чатов"""
        return self._get_flag('PRIVATE_CHAT_MODE', False)
    
    @property
    def test_mode(self) -> bool:
        """Тестовый режим (использует test_bot_token)"""
        return self._get_flag('TEST_MODE', False)
    
    @property
    def notifications_enabled(self) -> bool:
        """Уведомления в Telegram группу"""
        return self._get_flag('NOTIFICATIONS_ENABLED', True)

# Глобальный экземпляр
FLAGS = FeatureFlags()
```

## Установка флагов

### Через Environment

```bash
# В терминале
export PARSER_ENABLED=false
export PRIVATE_CHAT_MODE=true

# Или в .env файле
PARSER_ENABLED=true
GPT_ENABLED=true
PRIVATE_CHAT_MODE=false
TEST_MODE=false
```

### Через код (runtime)

```python
import os

# Включить тестовый режим
os.environ['TEST_MODE'] = 'true'

# Выключить парсер
os.environ['PARSER_ENABLED'] = 'false'
```

### Через админ-панель

```
/admin → 🎛 Feature Flags → Toggle
```

## Сценарии использования

### Локальная разработка

```bash
export PRIVATE_CHAT_MODE=true
export TEST_MODE=true
python run_bot_local.py
```

### Production

```bash
export PARSER_ENABLED=true
export GPT_ENABLED=true
export PRIVATE_CHAT_MODE=false
export TEST_MODE=false
python run_bot.py
```

### Отключение парсера (maintenance)

```bash
export PARSER_ENABLED=false
# Парсер не будет запускаться по расписанию
```

## Примеры в коде

### Parser

```python
# parser/scheduler_v2.py
async def scheduled_parse():
    if not FLAGS.parser_enabled:
        logger.info("Parser disabled by feature flag")
        return
    
    await parse_cian()
```

### GPT Classifier

```python
# parser/gpt_classifier.py
async def classify_property(description: str) -> str:
    if not FLAGS.gpt_enabled:
        return "unknown"  # Fallback без GPT
    
    return await call_gpt_api(description)
```

### Private Chat Mode

```python
# bot/handlers/__init__.py
@router.message()
async def check_chat_type(message: Message):
    if FLAGS.private_chat_mode:
        if message.chat.type != 'private':
            return  # Игнорируем
    
    # Продолжаем обработку
```

### Test Mode

```python
# bot/telegram_bot.py
def get_bot_token() -> str:
    if FLAGS.test_mode:
        return CONFIG.get('test_bot_token')
    return CONFIG.get('telegram_bot_token')
```

## Тесты

```bash
./ci-venv/bin/python3 -m pytest tests/test_feature_flags.py -v
```

```python
def test_flag_default_value():
    """Флаг возвращает default если не установлен"""
    # Убеждаемся что ENV не установлен
    os.environ.pop('TEST_FLAG', None)
    
    flags = FeatureFlags()
    assert flags._get_flag('TEST_FLAG', True) is True
    assert flags._get_flag('TEST_FLAG', False) is False

def test_flag_env_override():
    """ENV переопределяет default"""
    os.environ['PARSER_ENABLED'] = 'false'
    
    flags = FeatureFlags()
    assert flags.parser_enabled is False
    
    os.environ['PARSER_ENABLED'] = 'true'

def test_flag_truthy_values():
    """Различные truthy значения"""
    for value in ['true', 'True', 'TRUE', '1', 'yes', 'on']:
        os.environ['TEST_FLAG'] = value
        assert FLAGS._get_flag('TEST_FLAG', False) is True

def test_flag_falsy_values():
    """Различные falsy значения"""
    for value in ['false', 'False', 'FALSE', '0', 'no', 'off']:
        os.environ['TEST_FLAG'] = value
        assert FLAGS._get_flag('TEST_FLAG', True) is False
```

## Мониторинг

Через `/admin`:

```
🎛 Feature Flags

✅ PARSER_ENABLED
✅ GPT_ENABLED
❌ PRIVATE_CHAT_MODE
❌ TEST_MODE
✅ NOTIFICATIONS_ENABLED
```

## Best Practices

1. **Не хардкодить значения** — всегда используйте FLAGS
2. **Логировать изменения** — при toggle через админку
3. **Default = безопасное значение** — если флаг критичен
4. **Документировать** — описание каждого флага
