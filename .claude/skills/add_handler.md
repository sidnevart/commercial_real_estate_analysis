# Skill: Добавление нового хендлера

## Когда использовать
- Создание нового FSM-сценария (новая команда бота)
- Добавление callback-обработчиков
- Расширение существующих хендлеров

## Пайплайн

### 1. Создай файл хендлера

```python
# bot/handlers/new_feature.py

"""
Краткое описание: Что делает этот хендлер

Пошаговый диалог:
1. Шаг 1
2. Шаг 2
...
"""

import logging
from aiogram import Router, types, F
from aiogram.filters import Command, StateFilter
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import InlineKeyboardMarkup, InlineKeyboardButton

logger = logging.getLogger(__name__)

# Создай роутер с уникальным именем
feature_router = Router(name="new_feature")


class NewFeatureStates(StatesGroup):
    """Состояния FSM для нового сценария"""
    state_one = State()
    state_two = State()
    # ...
```

### 2. Определи клавиатуры

```python
def get_feature_keyboard() -> InlineKeyboardMarkup:
    """Клавиатура для шага X"""
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="✅ Да", callback_data="feature_yes"),
            InlineKeyboardButton(text="❌ Нет", callback_data="feature_no")
        ],
        [
            InlineKeyboardButton(text="⬅️ Назад", callback_data="feature_back"),
            InlineKeyboardButton(text="🚫 Отмена", callback_data="feature_cancel")
        ]
    ])
```

### 3. Создай обработчики

```python
# Команда старта
@feature_router.message(Command("newcmd"))
async def start_handler(message: types.Message, state: FSMContext):
    """Обработчик команды /newcmd"""
    await state.set_state(NewFeatureStates.state_one)
    await message.answer(
        "Текст приветствия",
        reply_markup=get_feature_keyboard()
    )


# Callback-обработчик
@feature_router.callback_query(F.data == "feature_yes")
async def yes_callback(callback: types.CallbackQuery, state: FSMContext):
    """Обработчик кнопки 'Да'"""
    await callback.answer()
    await state.set_state(NewFeatureStates.state_two)
    await callback.message.edit_text("Следующий шаг...")


# Обработчик отмены
@feature_router.callback_query(F.data == "feature_cancel")
async def cancel_callback(callback: types.CallbackQuery, state: FSMContext):
    """Обработчик отмены"""
    await callback.answer("Отменено")
    await state.clear()
    await callback.message.edit_text("Операция отменена.")
```

### 4. Зарегистрируй роутер

В `bot/handlers/__init__.py`:
```python
from .new_feature import feature_router

# Добавь в __all__
__all__ = ['market_router', 'evaluation_router', 'admin_router', 'feature_router']
```

В `bot/telegram_bot.py` в методе `setup_handlers()`:
```python
from bot.handlers import feature_router
self.dp.include_router(feature_router)
```

### 5. Добавь feature flag (опционально)

В `core/feature_flags.py`:
```python
DEFAULTS = {
    # ...
    'new_feature_enabled': True,
}
```

### 6. Создай тесты

```python
# tests/test_handlers_new_feature.py

import pytest
from bot.handlers.new_feature import NewFeatureStates

@pytest.mark.asyncio
async def test_start_command(mock_message, mock_fsm_context):
    from bot.handlers.new_feature import start_handler
    
    mock_message.text = "/newcmd"
    await start_handler(mock_message, mock_fsm_context)
    
    mock_fsm_context.set_state.assert_called_with(NewFeatureStates.state_one)
```

## Чеклист

- [ ] Роутер создан с уникальным именем
- [ ] StatesGroup определён
- [ ] Клавиатуры созданы
- [ ] Обработчик команды
- [ ] Callback-обработчики
- [ ] Обработчик отмены
- [ ] Обработчик "Назад"
- [ ] Роутер зарегистрирован
- [ ] Feature flag (если нужен)
- [ ] Тесты написаны
- [ ] Добавлено в `/help`
