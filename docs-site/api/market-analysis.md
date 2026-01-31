# Market Analysis API

API для анализа рынка коммерческой недвижимости.

## Обзор

Команда `/market` запускает FSM-flow для анализа рынка по адресу.

## FSM Flow

```mermaid
stateDiagram-v2
    [*] --> waiting_for_address: /market
    waiting_for_address --> confirming_address: Адрес введён
    confirming_address --> waiting_for_segment: ✅ Подтвердить
    confirming_address --> waiting_for_address: ❌ Ввести заново
    waiting_for_segment --> waiting_for_area: Сегмент выбран
    waiting_for_area --> waiting_for_deal_type: Площадь введена
    waiting_for_deal_type --> showing_results: Тип выбран
    showing_results --> [*]
```

## Handlers

### Entry Point

```python
@router.message(Command("market"))
async def cmd_market(message: Message, state: FSMContext) -> None:
    """
    Запуск анализа рынка.
    
    Отправляет приветственное сообщение и переводит в состояние
    ожидания ввода адреса.
    """
    await state.clear()
    await state.set_state(MarketAnalysisStates.waiting_for_address)
    
    await message.answer(
        "🏢 *Анализ рынка недвижимости*\n\n"
        "Введите адрес объекта для анализа.\n\n"
        "Примеры:\n"
        "• Москва, ул. Тверская, 12\n"
        "• Подольск, Ленина 15\n"
        "• МО, Химки, Юбилейный пр-т 1\n\n"
        "💡 Совет: указывайте полный адрес для точного геокодирования.\n\n"
        "Для отмены введите /cancel",
        parse_mode="Markdown"
    )
```

### Address Input

```python
@router.message(MarketAnalysisStates.waiting_for_address)
async def process_address(message: Message, state: FSMContext) -> None:
    """
    Обработка введённого адреса.
    
    1. Геокодирует адрес через Yandex API
    2. Сохраняет координаты в FSM data
    3. Показывает кнопки подтверждения
    """
    address = message.text.strip()
    
    # Геокодирование
    result = await geocode_address(address)
    
    if not result.success:
        await message.answer(
            "❌ *Адрес не найден*\n\n"
            "Возможные причины:\n"
            "• Опечатка в названии улицы\n"
            "• Отсутствует номер дома\n"
            "• Некорректный формат\n\n"
            "Попробуйте ввести адрес заново.",
            parse_mode="Markdown"
        )
        return
    
    # Сохраняем в state
    await state.update_data(
        address=result.normalized_address,
        latitude=result.latitude,
        longitude=result.longitude,
        district=result.district
    )
    
    await state.set_state(MarketAnalysisStates.confirming_address)
    
    await message.answer(
        f"📍 *Найден адрес:*\n{result.normalized_address}\n\n"
        f"🗺 Координаты: {result.latitude:.6f}, {result.longitude:.6f}\n"
        f"📌 Район: {result.district or 'не определён'}\n\n"
        "Подтвердите или введите заново:",
        parse_mode="Markdown",
        reply_markup=get_address_confirm_keyboard()
    )
```

### Address Confirmation

```python
@router.callback_query(F.data == "confirm_address")
async def confirm_address(callback: CallbackQuery, state: FSMContext) -> None:
    """Подтверждение адреса - переход к выбору сегмента"""
    await callback.answer()
    await state.set_state(MarketAnalysisStates.waiting_for_segment)
    
    await callback.message.edit_text(
        "🏢 *Выберите сегмент недвижимости:*",
        parse_mode="Markdown",
        reply_markup=get_segment_keyboard()
    )

@router.callback_query(F.data == "retry_address")
async def retry_address(callback: CallbackQuery, state: FSMContext) -> None:
    """Повторный ввод адреса"""
    await callback.answer()
    await state.set_state(MarketAnalysisStates.waiting_for_address)
    
    await callback.message.edit_text(
        "Введите адрес заново:"
    )
```

### Segment Selection

```python
@router.callback_query(F.data.startswith("segment:"))
async def select_segment(callback: CallbackQuery, state: FSMContext) -> None:
    """Выбор сегмента недвижимости"""
    await callback.answer()
    
    segment = callback.data.split(":")[1]  # office, retail, psn
    await state.update_data(segment=segment)
    await state.set_state(MarketAnalysisStates.waiting_for_area)
    
    await callback.message.edit_text(
        "📐 *Введите площадь объекта* (в м²):\n\n"
        "Например: 150",
        parse_mode="Markdown"
    )
```

### Area Input

```python
@router.message(MarketAnalysisStates.waiting_for_area)
async def process_area(message: Message, state: FSMContext) -> None:
    """Обработка площади"""
    try:
        area = float(message.text.replace(",", ".").replace(" ", ""))
        if area <= 0 or area > 100000:
            raise ValueError("Invalid area")
    except ValueError:
        await message.answer(
            "❌ Некорректная площадь.\n"
            "Введите число от 1 до 100000 м²"
        )
        return
    
    await state.update_data(area=area)
    await state.set_state(MarketAnalysisStates.waiting_for_deal_type)
    
    await message.answer(
        "💼 *Выберите тип сделки:*",
        parse_mode="Markdown",
        reply_markup=get_deal_type_keyboard()
    )
```

### Deal Type & Results

```python
@router.callback_query(F.data.startswith("deal:"))
async def select_deal_type(callback: CallbackQuery, state: FSMContext) -> None:
    """Выбор типа сделки и запуск анализа"""
    await callback.answer()
    
    deal_type = callback.data.split(":")[1]  # sale, rent
    await state.update_data(deal_type=deal_type)
    
    # Показываем индикатор загрузки
    await callback.message.edit_text("⏳ Анализирую рынок...")
    
    # Получаем данные из state
    data = await state.get_data()
    
    # Запускаем анализ
    result = await market_analyzer.analyze(
        address=data['address'],
        latitude=data['latitude'],
        longitude=data['longitude'],
        segment=data['segment'],
        area=data['area'],
        deal_type=deal_type
    )
    
    await state.set_state(MarketAnalysisStates.showing_results)
    
    if not result.success:
        await callback.message.edit_text(
            f"❌ *Ошибка анализа:*\n{result.error_message}",
            parse_mode="Markdown"
        )
        return
    
    # Форматируем результат
    formatted = MessageFormatter.format_market_result(result)
    
    await callback.message.edit_text(
        formatted,
        parse_mode="Markdown",
        reply_markup=get_results_keyboard()
    )
```

## Response Format

### Успешный результат

```
📊 *Результаты анализа рынка*

📍 *Адрес:* Москва, ул. Тверская, 12
🏢 *Сегмент:* Офис
📐 *Площадь:* 150 м²
💼 *Тип сделки:* Аренда

━━━━━━━━━━━━━━━━━━

📈 *Медианная ставка:* 25,000 ₽/м²/год
📉 *Мин. ставка:* 20,000 ₽/м²/год
📈 *Макс. ставка:* 32,000 ₽/м²/год

💰 *Расчётная годовая аренда:* 3,750,000 ₽
📊 *Годовой ГЭП:* 3,750,000 ₽

🔍 *Найдено аналогов:* 8

━━━━━━━━━━━━━━━━━━

📋 *Аналоги:*
1. Офис 140 м², 24,000 ₽/м² — 0.5 км
2. Офис 160 м², 26,000 ₽/м² — 0.8 км
3. Офис 145 м², 25,500 ₽/м² — 1.2 км
```

### Ошибка

```
❌ *Адрес не найден*

Возможные причины:
• Опечатка в названии улицы
• Отсутствует номер дома
• Некорректный формат

Попробуйте ввести адрес заново.
```

## MarketAnalyzer API

```python
class MarketAnalyzer:
    async def analyze(
        self,
        address: str,
        latitude: float,
        longitude: float,
        segment: str,
        area: float,
        deal_type: str,
        search_radius: float = 2.0
    ) -> MarketAnalysisResult:
        """
        Анализ рынка по параметрам.
        
        Args:
            address: Нормализованный адрес
            latitude: Широта
            longitude: Долгота
            segment: Сегмент (office, retail, psn)
            area: Площадь в м²
            deal_type: Тип сделки (sale, rent)
            search_radius: Радиус поиска в км
            
        Returns:
            MarketAnalysisResult с аналогами и метриками
        """
```

## Тесты

```bash
# Запуск тестов market_analysis
./ci-venv/bin/python3 -m pytest tests/test_handlers_market.py -v

# Конкретный тест
./ci-venv/bin/python3 -m pytest tests/test_handlers_market.py::TestAddressInput -v
```

### Покрытые сценарии

- ✅ Успешный полный flow
- ✅ Адрес не найден
- ✅ Повторный ввод адреса
- ✅ Некорректная площадь
- ✅ Отмена через /cancel
- ✅ Нет аналогов в радиусе
- ✅ Различные сегменты
- ✅ Продажа и аренда
