# Feature Flags

Система управления фичами в проекте.

## Обзор

Feature Flags позволяют включать/выключать функциональность без изменения кода и передеплоя.

```mermaid
graph LR
    A[config.yaml] --> B[FeatureFlags]
    C[Environment] --> B
    B --> D[Bot]
    B --> E[Parser]
    B --> F[Scheduler]
```

## Доступные флаги

| Флаг | Описание | Default |
|------|----------|---------|
| `parser_enabled` | Включить парсер данных | `true` |
| `scheduler_enabled` | Планировщик задач | `true` |
| `gpt_enabled` | GPT-классификатор | `true` |
| `local_mode` | Локальный режим (без внешних API) | `false` |
| `private_chat_mode` | Тестирование в приватном чате | `false` |
| `test_mode` | Тестовый режим (test_bot_token) | `false` |

## Использование

### Проверка флага

```python
from core.feature_flags import feature_flags

if feature_flags.parser_enabled:
    run_parser()

if feature_flags.gpt_enabled:
    result = await classify_with_gpt(data)
else:
    result = classify_manually(data)
```

### Переключение флага

```python
from core.feature_flags import toggle_parser, toggle_gpt

# Переключить парсер
new_state = toggle_parser()  # Returns new state (bool)

# Переключить GPT
toggle_gpt()
```

### Получение всех флагов

```python
all_flags = feature_flags.get_all()
# {'parser_enabled': True, 'gpt_enabled': False, ...}
```

### Перезагрузка из конфига

```python
feature_flags.reload()  # Перечитывает config.yaml
```

## Конфигурация

### config.yaml

```yaml
# Feature flags
parser_enabled: true
scheduler_enabled: true
gpt_enabled: true
local_mode: false
```

### Environment variables

Environment переменные имеют приоритет над config.yaml:

```bash
export PARSER_ENABLED=false
export GPT_ENABLED=false
export PRIVATE_CHAT_MODE=true
export TEST_MODE=true
```

## Реализация

### FeatureFlags класс

```python
# core/feature_flags.py
import os
from core.config import CONFIG

class FeatureFlags:
    """Централизованное управление feature flags"""
    
    DEFAULTS = {
        'parser_enabled': True,
        'scheduler_enabled': True,
        'gpt_enabled': True,
        'local_mode': False,
        'private_chat_mode': False,
        'test_mode': False,
    }
    
    def __init__(self):
        self._flags = {}
        self.reload()
    
    def reload(self):
        """Перезагрузить флаги из конфига и env"""
        for flag, default in self.DEFAULTS.items():
            # Приоритет: ENV > config.yaml > default
            env_value = os.getenv(flag.upper())
            if env_value is not None:
                self._flags[flag] = env_value.lower() in ('true', '1', 'yes')
            else:
                self._flags[flag] = CONFIG.get(flag, default)
    
    @property
    def parser_enabled(self) -> bool:
        return self._flags.get('parser_enabled', True)
    
    @property
    def private_chat_mode(self) -> bool:
        return self._flags.get('private_chat_mode', False)
    
    # ... другие properties
    
    def get_all(self) -> dict:
        return self._flags.copy()

# Глобальный singleton
feature_flags = FeatureFlags()
```

## Админ-панель

Флаги можно управлять через `/admin`:

1. `/admin` → Панель администратора
2. 🔧 Парсер → Toggle парсер
3. 🔄 Обновить флаги → Перезагрузить из конфига

```mermaid
sequenceDiagram
    participant A as Admin
    participant B as Bot
    participant F as FeatureFlags
    
    A->>B: /admin
    B->>A: Панель админа
    A->>B: Toggle парсер
    B->>F: toggle_parser()
    F-->>B: new_state
    B->>A: Парсер: ✅/❌
```

## Примеры использования

### Условный GPT-анализ

```python
async def analyze_property(property_data):
    if feature_flags.gpt_enabled:
        classification = await gpt_classify(property_data)
    else:
        classification = rule_based_classify(property_data)
    return classification
```

### Private Chat Mode

```python
# run_bot_local.py
os.environ['PRIVATE_CHAT_MODE'] = 'true'
os.environ['TEST_MODE'] = 'true'

# telegram_bot.py
class RealEstateBot:
    def __init__(self):
        self._private_chat_mode = feature_flags.private_chat_mode
        
    async def send_lot_analysis(self, lot):
        if self._private_chat_mode and self._private_chat_id:
            # Отправляем в приватный чат вместо группы
            await self.bot.send_message(self._private_chat_id, ...)
        else:
            await self.bot.send_message(self.group_id, ...)
```

### Graceful degradation

```python
async def get_market_data(address):
    if feature_flags.local_mode:
        return get_cached_data(address)
    
    try:
        return await fetch_from_api(address)
    except APIError:
        logger.warning("API unavailable, using cache")
        return get_cached_data(address)
```

## Best Practices

::: tip Рекомендации
1. **Default = enabled** — новые фичи включены по умолчанию
2. **Gradual rollout** — сначала тестируйте на себе
3. **Kill switch** — всегда можно быстро отключить
4. **Logging** — логируйте изменения флагов
5. **Cleanup** — удаляйте старые флаги
:::

::: warning Избегайте
- Слишком много вложенных проверок флагов
- Флагов без документации
- Флагов, которые никогда не удаляются
:::
