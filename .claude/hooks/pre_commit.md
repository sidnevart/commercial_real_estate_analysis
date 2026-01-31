# Hook: Перед коммитом

> Этот hook выполняется ПЕРЕД git commit.

## Обязательные проверки

### 1. 🧪 Все тесты проходят

```bash
pytest tests/ -v
```

Ожидаемый результат:
```
=============== X passed in Y.YYs ===============
```

**Если есть падения — НЕ КОММИТЬ!**

### 2. 📝 Проверь изменённые файлы

```bash
git status
git diff --stat
```

Убедись что:
- Нет случайных файлов (`.pyc`, `__pycache__`, логи)
- Все нужные файлы добавлены
- Нет чувствительных данных (токены, пароли)

### 3. 🔍 Финальный review

```bash
git diff --cached  # Показать что будет закоммичено
```

Чеклист:
- [ ] Нет `print()` для отладки
- [ ] Нет закомментированного кода
- [ ] Нет TODO без issue/задачи
- [ ] Нет хардкод токенов/секретов

### 4. 📋 Формат commit message

```
<type>(<scope>): <description>

[optional body]

[optional footer]
```

**Types:**
- `feat` — новая функциональность
- `fix` — исправление бага
- `test` — добавление/изменение тестов
- `refactor` — рефакторинг без изменения поведения
- `docs` — документация
- `chore` — настройка, конфиги

**Examples:**
```
feat(handlers): add /market FSM flow

- 6 states for market analysis
- Address geocoding integration
- Segment and deal type selection

Closes #123
```

```
fix(bot): handle geocoder timeout

Added retry logic with 3 attempts and exponential backoff.
```

```
test(handlers): add market_analysis tests

- test_market_start_command
- test_address_confirmation
- test_segment_selection
- test_cancel_flow
```

## Чеклист

```markdown
## Pre-commit checklist

- [ ] `pytest tests/ -v` — все тесты проходят
- [ ] `git diff --cached` — проверил изменения
- [ ] Нет отладочных print/console.log
- [ ] Нет секретов в коде
- [ ] Commit message соответствует формату
```

## Команды

```bash
# Добавить файлы
git add <files>

# Проверить что будет закоммичено
git diff --cached

# Коммит
git commit -m "type(scope): description"

# Если нужно исправить последний коммит
git commit --amend
```
