# Добавление хэндлера

Пошаговое руководство по добавлению нового FSM-хэндлера.

## Обзор процесса

```mermaid
flowchart TD
    A[Создать States] --> B[Создать keyboards]
    B --> C[Реализовать handlers]
    C --> D[Зарегистрировать router]
    D --> E[Написать тесты]
    E --> F[Обновить документацию]
```

## Шаг 1: Создание States

### Определение состояний

```python
# bot/handlers/my_feature.py
from aiogram.fsm.state import State, StatesGroup

class MyFeatureStates(StatesGroup):
    """Состояния для моей фичи"""
    waiting_for_input = State()      # Ожидание ввода
    confirming = State()             # Подтверждение
    processing = State()             # Обработка
```

### Правила именования

- `waiting_for_*` — ожидание ввода
- `selecting_*` — выбор из вариантов
- `confirming_*` — подтверждение
- `entering_*` — ввод данных
- `processing` — обработка

## Шаг 2: Создание клавиатур

### Inline клавиатура

```python
from aiogram.types import InlineKeyboardMarkup, InlineKeyboardButton

def get_confirm_keyboard() -> InlineKeyboardMarkup:
    """Клавиатура подтверждения"""
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="✅ Подтвердить", callback_data="myfeature_confirm"),
            InlineKeyboardButton(text="❌ Отмена", callback_data="myfeature_cancel"),
        ],
        [
            InlineKeyboardButton(text="⬅️ Назад", callback_data="myfeature_back"),
        ]
    ])
```

### Правила именования callback_data

```
{feature}_{action}
{feature}_{category}_{value}
```

Примеры:
- `myfeature_confirm`
- `myfeature_option_a`
- `myfeature_back_step1`

## Шаг 3: Реализация handlers

### Команда

```python
from aiogram import Router, types
from aiogram.filters import Command
from aiogram.fsm.context import FSMContext

router = Router(name="my_feature")

@router.message(Command("mycommand"))
async def cmd_mycommand(message: types.Message, state: FSMContext):
    """Обработчик команды /mycommand"""
    await state.clear()
    
    await message.answer(
        "🎯 <b>Моя фича</b>\n\n"
        "Введите данные:",
        parse_mode="HTML"
    )
    
    await state.set_state(MyFeatureStates.waiting_for_input)
```

### Обработка ввода

```python
@router.message(MyFeatureStates.waiting_for_input)
async def handle_input(message: types.Message, state: FSMContext):
    """Обработка ввода данных"""
    user_input = message.text.strip()
    
    # Валидация
    if len(user_input) < 3:
        await message.answer("⚠️ Слишком короткий ввод. Попробуйте ещё раз.")
        return
    
    # Сохраняем данные
    await state.update_data(user_input=user_input)
    
    # Переходим к следующему состоянию
    await message.answer(
        f"Вы ввели: {user_input}\n\nПодтверждаете?",
        reply_markup=get_confirm_keyboard()
    )
    
    await state.set_state(MyFeatureStates.confirming)
```

### Обработка callback

```python
from aiogram import F

@router.callback_query(F.data == "myfeature_confirm")
async def handle_confirm(callback: types.CallbackQuery, state: FSMContext):
    """Подтверждение"""
    await callback.answer()
    
    data = await state.get_data()
    user_input = data.get('user_input')
    
    await callback.message.edit_text(
        f"✅ Подтверждено: {user_input}\n\n"
        "Обработка...",
    )
    
    await state.set_state(MyFeatureStates.processing)
    
    # Выполняем действие
    result = await process_data(user_input)
    
    await callback.message.edit_text(f"🎉 Результат: {result}")
    
    await state.clear()
```

### Отмена

```python
@router.message(Command("cancel"), MyFeatureStates)
async def cmd_cancel(message: types.Message, state: FSMContext):
    """Отмена операции"""
    current_state = await state.get_state()
    if current_state is None:
        return
    
    await state.clear()
    await message.answer("❌ Операция отменена.")

@router.callback_query(F.data == "myfeature_cancel")
async def handle_cancel_callback(callback: types.CallbackQuery, state: FSMContext):
    """Отмена через callback"""
    await callback.answer()
    await state.clear()
    await callback.message.edit_text("❌ Операция отменена.")
```

### Навигация назад

```python
@router.callback_query(F.data == "myfeature_back")
async def handle_back(callback: types.CallbackQuery, state: FSMContext):
    """Назад к предыдущему шагу"""
    await callback.answer()
    
    await callback.message.edit_text("Введите данные:")
    
    await state.set_state(MyFeatureStates.waiting_for_input)
```

## Шаг 4: Регистрация router

### В handlers/__init__.py

```python
# bot/handlers/__init__.py
from bot.handlers.market_analysis import market_router
from bot.handlers.lot_evaluation import evaluation_router
from bot.handlers.admin import admin_router
from bot.handlers.my_feature import router as my_feature_router  # Добавить

__all__ = [
    'market_router',
    'evaluation_router', 
    'admin_router',
    'my_feature_router',  # Добавить
]
```

### В telegram_bot.py

```python
# bot/telegram_bot.py
from bot.handlers import (
    market_router,
    evaluation_router,
    admin_router,
    my_feature_router,  # Добавить
)

class RealEstateBot:
    def __init__(self):
        # ...
        self.dp.include_router(market_router)
        self.dp.include_router(evaluation_router)
        self.dp.include_router(admin_router)
        self.dp.include_router(my_feature_router)  # Добавить
```

## Шаг 5: Написание тестов

### Структура тестов

```python
# tests/test_handlers_myfeature.py
import pytest
from unittest.mock import patch, AsyncMock, MagicMock

from bot.handlers.my_feature import (
    MyFeatureStates,
    cmd_mycommand,
    handle_input,
    handle_confirm,
    handle_cancel_callback,
)

class TestMyCommandCommand:
    @pytest.mark.asyncio
    async def test_command_starts_flow(self, mock_message, mock_fsm_context):
        """Команда /mycommand должна начать flow"""
        mock_message.text = "/mycommand"
        
        await cmd_mycommand(mock_message, mock_fsm_context)
        
        mock_fsm_context.clear.assert_called_once()
        mock_fsm_context.set_state.assert_called_once()
        mock_message.answer.assert_called_once()

class TestInputHandling:
    @pytest.mark.asyncio
    async def test_valid_input(self, mock_message, mock_fsm_context):
        """Корректный ввод"""
        mock_message.text = "test data"
        
        await handle_input(mock_message, mock_fsm_context)
        
        mock_fsm_context.update_data.assert_called()
        mock_fsm_context.set_state.assert_called()
    
    @pytest.mark.asyncio
    async def test_invalid_input_too_short(self, mock_message, mock_fsm_context):
        """Слишком короткий ввод"""
        mock_message.text = "ab"
        
        await handle_input(mock_message, mock_fsm_context)
        
        mock_fsm_context.set_state.assert_not_called()

class TestConfirmation:
    @pytest.mark.asyncio
    async def test_confirm(self, mock_callback_query, mock_fsm_context):
        """Подтверждение"""
        mock_callback_query.data = "myfeature_confirm"
        mock_fsm_context._data = {'user_input': 'test'}
        
        with patch('bot.handlers.my_feature.process_data', AsyncMock(return_value="OK")):
            await handle_confirm(mock_callback_query, mock_fsm_context)
        
        mock_callback_query.answer.assert_called_once()
        mock_fsm_context.clear.assert_called_once()
```

## Шаг 6: Документация

### Обновить docs-site

1. Создать `docs-site/api/my-feature.md`
2. Добавить в sidebar в `.vitepress/config.mts`
3. Обновить FSM диаграмму

## Чеклист

- [ ] Создать StatesGroup
- [ ] Создать клавиатуры
- [ ] Реализовать command handler
- [ ] Реализовать message handlers
- [ ] Реализовать callback handlers
- [ ] Добавить отмену
- [ ] Добавить навигацию назад
- [ ] Зарегистрировать router
- [ ] Написать тесты (min 80% coverage)
- [ ] Обновить документацию
