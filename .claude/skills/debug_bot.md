# Skill: Отладка Telegram бота

## Когда использовать
- Бот не отвечает на команды
- Callback не работает
- FSM "застревает" в состоянии
- Ошибки при отправке сообщений

## Диагностика

### 1. Проверь логи

```bash
# Запуск с детальными логами
python run_bot_local.py 2>&1 | tee bot_debug.log
```

Ищи в логах:
- `Failed to` — ошибки
- `Exception` — исключения
- `Timeout` — таймауты сети

### 2. Проверь feature flags

```python
from core.feature_flags import feature_flags

print(feature_flags.get_all())
# Убедись что нужные флаги включены
```

### 3. Проверь конфигурацию

```python
from core.config import CONFIG

print(CONFIG.get('telegram_bot_token'))  # Токен есть?
print(CONFIG.get('telegram_group_id'))   # Group ID корректный?
```

## Частые проблемы

### Бот не отвечает на команды

**Причина 1:** Команда не зарегистрирована
```python
# Проверь в telegram_bot.py setup_handlers()
self.dp.message(Command("your_command"))(self.your_handler)
```

**Причина 2:** Роутер не подключён
```python
# Проверь в setup_handlers()
self.dp.include_router(your_router)
```

**Причина 3:** Feature flag выключен
```python
# Проверь что флаг включён
feature_flags.is_enabled('your_feature_enabled')
```

### Callback не работает

**Причина 1:** Неверный callback_data
```python
# В клавиатуре
InlineKeyboardButton(text="...", callback_data="prefix_action")

# В обработчике
@router.callback_query(F.data == "prefix_action")  # Должно совпадать!
```

**Причина 2:** Обработчик не async
```python
# ❌ Неправильно
def handler(callback, state):
    pass

# ✅ Правильно
async def handler(callback: types.CallbackQuery, state: FSMContext):
    await callback.answer()
```

### FSM застревает

**Причина 1:** Состояние не сбрасывается
```python
# Добавь обработчик отмены
@router.callback_query(F.data == "cancel")
async def cancel(callback, state: FSMContext):
    await state.clear()  # Обязательно!
    await callback.message.edit_text("Отменено")
```

**Причина 2:** Данные не сохраняются
```python
# Проверь что используешь await
await state.update_data(key=value)  # ✅
state.update_data(key=value)        # ❌ Не сработает
```

### Ошибки сети

**TelegramNetworkError:**
```python
# Увеличь таймауты в telegram_bot.py
timeout = ClientTimeout(total=60, connect=10, sock_read=30)
```

**Rate limit:**
```python
# Добавь задержку между сообщениями
await asyncio.sleep(0.5)
```

## Инструменты отладки

### Проверка состояния FSM

```python
@router.message(Command("debug_state"))
async def debug_state(message: types.Message, state: FSMContext):
    current_state = await state.get_state()
    data = await state.get_data()
    await message.answer(f"State: {current_state}\nData: {data}")
```

### Логирование callbacks

```python
@router.callback_query()
async def log_all_callbacks(callback: types.CallbackQuery):
    logger.info(f"Callback: {callback.data} from {callback.from_user.id}")
```

### Тестовый запуск

```bash
# Локальный режим с тестовым ботом
python run_bot_local.py

# Проверь в личном чате:
# /start → должен ответить
# /market → должен начать FSM
```

## Чеклист отладки

- [ ] Токен корректный?
- [ ] Feature flags включены?
- [ ] Роутер зарегистрирован?
- [ ] Callback_data совпадает?
- [ ] Все методы async?
- [ ] await используется?
- [ ] Логи проверены?
