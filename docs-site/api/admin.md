# Admin Panel API

API админ-панели для управления ботом.

## Обзор

Команда `/admin` доступна только пользователям из списка `admin_user_ids`.

## Доступ

```yaml
# config.yaml
admin_user_ids:
  - 764315256  # Основной админ
  - 123456789  # Дополнительный админ
```

## Функции

| Функция | Описание |
|---------|----------|
| Feature Flags | Управление флагами функций |
| Parser Control | Запуск/остановка парсера |
| Statistics | Статистика использования |
| Subscribers | Управление подписчиками |

## FSM Flow

```mermaid
stateDiagram-v2
    [*] --> main_menu: /admin
    main_menu --> feature_flags: 🎛 Feature Flags
    main_menu --> parser_control: 🔄 Парсер
    main_menu --> stats: 📊 Статистика
    main_menu --> subscribers: 👥 Подписчики
    
    feature_flags --> main_menu: ◀️ Назад
    parser_control --> main_menu: ◀️ Назад
    stats --> main_menu: ◀️ Назад
    subscribers --> main_menu: ◀️ Назад
```

## Handlers

### Entry Point

```python
@router.message(Command("admin"))
async def cmd_admin(message: Message, state: FSMContext) -> None:
    """Вход в админ-панель"""
    user_id = message.from_user.id
    admin_ids = CONFIG.get('admin_user_ids', [])
    
    if user_id not in admin_ids:
        await message.answer("⛔ Доступ запрещён")
        return
    
    await state.set_state(AdminStates.main_menu)
    
    await message.answer(
        "🔧 *Панель администратора*\n\n"
        "Выберите действие:",
        parse_mode="Markdown",
        reply_markup=get_admin_menu_keyboard()
    )

def get_admin_menu_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🎛 Feature Flags", callback_data="admin:flags")],
        [InlineKeyboardButton(text="🔄 Парсер", callback_data="admin:parser")],
        [InlineKeyboardButton(text="📊 Статистика", callback_data="admin:stats")],
        [InlineKeyboardButton(text="👥 Подписчики", callback_data="admin:subscribers")],
    ])
```

### Feature Flags

```python
@router.callback_query(F.data == "admin:flags")
async def show_feature_flags(callback: CallbackQuery, state: FSMContext) -> None:
    """Показать текущие feature flags"""
    await callback.answer()
    await state.set_state(AdminStates.feature_flags)
    
    flags_status = [
        f"{'✅' if FLAGS.parser_enabled else '❌'} PARSER_ENABLED",
        f"{'✅' if FLAGS.gpt_enabled else '❌'} GPT_ENABLED",
        f"{'✅' if FLAGS.private_chat_mode else '❌'} PRIVATE_CHAT_MODE",
        f"{'✅' if FLAGS.test_mode else '❌'} TEST_MODE",
    ]
    
    await callback.message.edit_text(
        "🎛 *Feature Flags*\n\n" + "\n".join(flags_status),
        parse_mode="Markdown",
        reply_markup=get_flags_keyboard()
    )

def get_flags_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(
            text=f"{'🟢' if FLAGS.parser_enabled else '🔴'} Parser",
            callback_data="flag:toggle:PARSER_ENABLED"
        )],
        [InlineKeyboardButton(
            text=f"{'🟢' if FLAGS.gpt_enabled else '🔴'} GPT",
            callback_data="flag:toggle:GPT_ENABLED"
        )],
        [InlineKeyboardButton(text="◀️ Назад", callback_data="admin:back")],
    ])

@router.callback_query(F.data.startswith("flag:toggle:"))
async def toggle_flag(callback: CallbackQuery, state: FSMContext) -> None:
    """Переключение флага"""
    flag_name = callback.data.split(":")[2]
    
    current_value = os.environ.get(flag_name, "true").lower() == "true"
    new_value = "false" if current_value else "true"
    os.environ[flag_name] = new_value
    
    await callback.answer(f"{flag_name} = {new_value}")
    await show_feature_flags(callback, state)
```

### Parser Control

```python
@router.callback_query(F.data == "admin:parser")
async def show_parser_control(callback: CallbackQuery, state: FSMContext) -> None:
    """Управление парсером"""
    await callback.answer()
    await state.set_state(AdminStates.parser_control)
    
    # Проверяем статус парсера
    parser_status = "🟢 Активен" if FLAGS.parser_enabled else "🔴 Остановлен"
    last_run = get_last_parser_run()
    
    await callback.message.edit_text(
        f"🔄 *Управление парсером*\n\n"
        f"Статус: {parser_status}\n"
        f"Последний запуск: {last_run}\n",
        parse_mode="Markdown",
        reply_markup=get_parser_control_keyboard()
    )

def get_parser_control_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="▶️ Запустить парсинг", callback_data="parser:run")],
        [InlineKeyboardButton(text="⏸ Остановить", callback_data="parser:stop")],
        [InlineKeyboardButton(text="📋 Логи", callback_data="parser:logs")],
        [InlineKeyboardButton(text="◀️ Назад", callback_data="admin:back")],
    ])
```

### Statistics

```python
@router.callback_query(F.data == "admin:stats")
async def show_statistics(callback: CallbackQuery, state: FSMContext) -> None:
    """Показать статистику"""
    await callback.answer()
    await state.set_state(AdminStates.stats)
    
    stats = await get_bot_statistics()
    
    await callback.message.edit_text(
        f"📊 *Статистика бота*\n\n"
        f"👥 Всего пользователей: {stats['total_users']}\n"
        f"📨 Запросов сегодня: {stats['requests_today']}\n"
        f"🏢 Анализов рынка: {stats['market_analyses']}\n"
        f"🎯 Оценок лотов: {stats['lot_evaluations']}\n\n"
        f"📅 Дата: {datetime.now().strftime('%Y-%m-%d %H:%M')}",
        parse_mode="Markdown",
        reply_markup=get_back_keyboard()
    )
```

### Subscribers Management

```python
@router.callback_query(F.data == "admin:subscribers")
async def show_subscribers(callback: CallbackQuery, state: FSMContext) -> None:
    """Управление подписчиками"""
    await callback.answer()
    
    subscribers = load_subscribers()
    
    text = f"👥 *Подписчики* ({len(subscribers)})\n\n"
    for sub in subscribers[:10]:  # Показываем первые 10
        text += f"• {sub['user_id']} - {sub.get('username', 'N/A')}\n"
    
    if len(subscribers) > 10:
        text += f"\n... и ещё {len(subscribers) - 10}"
    
    await callback.message.edit_text(
        text,
        parse_mode="Markdown",
        reply_markup=get_subscribers_keyboard()
    )

def get_subscribers_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="📤 Экспорт", callback_data="subs:export")],
        [InlineKeyboardButton(text="📢 Рассылка", callback_data="subs:broadcast")],
        [InlineKeyboardButton(text="◀️ Назад", callback_data="admin:back")],
    ])
```

## Response Format

### Main Menu

```
🔧 *Панель администратора*

Выберите действие:

[🎛 Feature Flags]
[🔄 Парсер]
[📊 Статистика]
[👥 Подписчики]
```

### Feature Flags

```
🎛 *Feature Flags*

✅ PARSER_ENABLED
✅ GPT_ENABLED
❌ PRIVATE_CHAT_MODE
✅ TEST_MODE

[🟢 Parser]
[🟢 GPT]
[◀️ Назад]
```

### Statistics

```
📊 *Статистика бота*

👥 Всего пользователей: 156
📨 Запросов сегодня: 45
🏢 Анализов рынка: 234
🎯 Оценок лотов: 89

📅 Дата: 2026-01-29 02:30
```

## Безопасность

### Проверка доступа

```python
def is_admin(user_id: int) -> bool:
    """Проверка является ли пользователь админом"""
    admin_ids = CONFIG.get('admin_user_ids', [])
    return user_id in admin_ids

# Middleware для админских хэндлеров
class AdminMiddleware(BaseMiddleware):
    async def __call__(self, handler, event, data):
        if not is_admin(event.from_user.id):
            await event.answer("⛔ Доступ запрещён")
            return
        return await handler(event, data)
```

### Логирование действий

```python
@router.callback_query(F.data.startswith("flag:toggle:"))
async def toggle_flag(callback: CallbackQuery, state: FSMContext) -> None:
    flag_name = callback.data.split(":")[2]
    
    # Логируем действие админа
    logger.info(
        f"Admin action: {callback.from_user.id} toggled {flag_name}"
    )
    
    # ... toggle logic
```

## Тесты

```bash
# Все тесты admin
./ci-venv/bin/python3 -m pytest tests/test_handlers_admin.py -v

# Тесты доступа
./ci-venv/bin/python3 -m pytest tests/test_handlers_admin.py::TestAdminAccess -v
```

### Покрытые сценарии

- ✅ Доступ для админа
- ✅ Отказ для не-админа
- ✅ Переключение флагов
- ✅ Просмотр статистики
- ✅ Управление парсером
- ✅ Просмотр подписчиков
- ✅ Навигация по меню
