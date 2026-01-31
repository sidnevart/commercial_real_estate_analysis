# Command: /refactor

> Рефакторинг файла или функции

## Использование

```
/refactor file.py                    # Рефакторинг всего файла
/refactor file.py::function_name     # Рефакторинг функции
/refactor file.py --extract-method   # Извлечь метод
/refactor file.py --reduce-duplication  # Убрать дублирование
```

## Что делает

1. **Анализирует** текущий код
2. **Выявляет** проблемы (code smells)
3. **Предлагает** рефакторинг
4. **Применяет** изменения (с подтверждением)
5. **Запускает** тесты

## Code Smells для поиска

### Длинная функция (>30 строк)
```python
# ❌ До
async def process_lot(lot_data):
    # 50 строк кода...
    pass

# ✅ После
async def process_lot(lot_data):
    validated = await validate_lot(lot_data)
    geocoded = await geocode_lot(validated)
    saved = await save_lot(geocoded)
    await notify_lot(saved)
```

### Дублирование кода
```python
# ❌ До
@router.callback_query(F.data == "market_cancel")
async def market_cancel(callback, state):
    await state.clear()
    await callback.answer("Отменено")
    await callback.message.edit_text("Операция отменена.")

@router.callback_query(F.data == "eval_cancel")
async def eval_cancel(callback, state):
    await state.clear()
    await callback.answer("Отменено")
    await callback.message.edit_text("Операция отменена.")

# ✅ После
async def handle_cancel(callback, state):
    await state.clear()
    await callback.answer("Отменено")
    await callback.message.edit_text("Операция отменена.")

@router.callback_query(F.data == "market_cancel")
async def market_cancel(callback, state):
    await handle_cancel(callback, state)
```

### Магические числа
```python
# ❌ До
if area > 1000000:
    return "Too large"

# ✅ После
MAX_AREA_SQM = 1_000_000

if area > MAX_AREA_SQM:
    return "Too large"
```

### Глубокая вложенность
```python
# ❌ До
if condition1:
    if condition2:
        if condition3:
            do_something()

# ✅ После (early return)
if not condition1:
    return
if not condition2:
    return
if not condition3:
    return
do_something()
```

## Формат вывода

```markdown
## /refactor bot/handlers/market_analysis.py

### Анализ

**Файл:** `bot/handlers/market_analysis.py` (440 строк)

### Найденные проблемы

#### 1. 🟡 Дублирование кода (строки 150-165, 280-295)
Функции `market_cancel` и обработка ошибок дублируют логику.

#### 2. 🟡 Длинная функция (строки 200-280)
Функция `process_address` — 80 строк, делает слишком много.

#### 3. 🔵 Магические числа (строка 45)
`if area > 1000000` — что это за значение?

### Предлагаемые изменения

#### Изменение 1: Извлечь общую функцию отмены

```python
# Новая функция
async def handle_cancel(callback: types.CallbackQuery, state: FSMContext):
    """Общий обработчик отмены для всех FSM."""
    await state.clear()
    await callback.answer("Отменено")
    await callback.message.edit_text(
        "❌ Операция отменена.\n\n"
        "Используйте /market для нового анализа."
    )
```

#### Изменение 2: Разбить process_address

```python
# Было: одна большая функция
async def process_address(message, state):
    # 80 строк...

# Станет: несколько маленьких
async def process_address(message, state):
    address = extract_address(message.text)
    geo_result = await geocode_with_retry(address)
    if not geo_result:
        await handle_geocoding_error(message)
        return
    await save_and_confirm(message, state, geo_result)
```

### Применить изменения?

- [ ] Изменение 1
- [ ] Изменение 2
- [ ] Изменение 3

Напиши `/refactor apply 1,2` чтобы применить
```

## Процесс рефакторинга

```
1. /refactor file.py
   ↓
2. Выбрать изменения для применения
   ↓
3. /refactor apply 1,2
   ↓
4. Автоматический запуск тестов
   ↓
5. Тесты прошли? → Готово
   Тесты упали? → Откат + диагностика
```

## Правила

1. **Маленькие шаги** — один рефакторинг за раз
2. **Тесты после каждого** — проверяем что не сломали
3. **Не меняем поведение** — только структуру кода
4. **Сохраняем историю** — понятные коммиты
