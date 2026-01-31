# Lot Evaluation API

API для оценки инвестиционной привлекательности лотов.

## Обзор

Команда `/evaluate` запускает FSM-flow для оценки лота по KPI.

## FSM Flow

```mermaid
stateDiagram-v2
    [*] --> waiting_for_address: /evaluate
    waiting_for_address --> confirming_address: Адрес/URL введён
    confirming_address --> waiting_for_segment: ✅ Подтвердить
    confirming_address --> waiting_for_address: ❌ Ввести заново
    waiting_for_segment --> waiting_for_area: Сегмент выбран
    waiting_for_area --> waiting_for_price: Площадь введена
    waiting_for_price --> waiting_for_deal_type: Цена введена
    waiting_for_deal_type --> waiting_for_kpi: Тип выбран
    waiting_for_kpi --> showing_results: KPI выбраны
    showing_results --> [*]
```

## KPI параметры (из ТЗ)

| Параметр | Default | Описание |
|----------|---------|----------|
| `min_yield` | 10% | Минимальная доходность |
| `max_payback_years` | 10 | Максимальный срок окупаемости |
| `min_profitability` | 15% | Минимальная рентабельность |

## Handlers

### Entry Point

```python
@router.message(Command("evaluate"))
async def cmd_evaluate(message: Message, state: FSMContext) -> None:
    """
    Запуск оценки лота.
    
    Принимает:
    - Адрес объекта
    - Ссылку на CIAN
    - ID лота с torgi.gov.ru
    """
    await state.clear()
    await state.set_state(EvaluationStates.waiting_for_address)
    
    await message.answer(
        "🎯 *Оценка лота*\n\n"
        "Введите данные объекта для оценки:\n\n"
        "• Адрес объекта, или\n"
        "• Ссылку на CIAN, или\n"
        "• ID лота с torgi.gov.ru\n\n"
        "Примеры:\n"
        "• Москва, Ленинский пр-т 42\n"
        "• https://cian.ru/sale/commercial/123456\n\n"
        "Для отмены введите /cancel",
        parse_mode="Markdown"
    )
```

### Price Input

```python
@router.message(EvaluationStates.waiting_for_price)
async def process_price(message: Message, state: FSMContext) -> None:
    """Обработка цены лота"""
    try:
        # Парсим различные форматы: "50000000", "50 000 000", "50млн", "50 млн"
        price_text = message.text.lower().replace(" ", "").replace(",", ".")
        
        if "млн" in price_text:
            price = float(price_text.replace("млн", "")) * 1_000_000
        elif "тыс" in price_text:
            price = float(price_text.replace("тыс", "")) * 1_000
        else:
            price = float(price_text)
        
        if price <= 0:
            raise ValueError("Invalid price")
            
    except ValueError:
        await message.answer(
            "❌ Некорректная цена.\n"
            "Введите число, например: 50000000 или 50 млн"
        )
        return
    
    await state.update_data(price=price)
    await state.set_state(EvaluationStates.waiting_for_deal_type)
    
    await message.answer(
        "💼 *Выберите тип сделки:*",
        parse_mode="Markdown",
        reply_markup=get_deal_type_keyboard()
    )
```

### KPI Selection

```python
@router.callback_query(F.data.startswith("deal:"), EvaluationStates.waiting_for_deal_type)
async def select_deal_type(callback: CallbackQuery, state: FSMContext) -> None:
    """Выбор типа сделки"""
    await callback.answer()
    
    deal_type = callback.data.split(":")[1]
    await state.update_data(deal_type=deal_type)
    await state.set_state(EvaluationStates.waiting_for_kpi)
    
    await callback.message.edit_text(
        "📊 *Параметры KPI для оценки:*\n\n"
        "*Стандартные (из ТЗ):*\n"
        "• Мин. доходность: 10%\n"
        "• Макс. срок окупаемости: 10 лет\n"
        "• Мин. рентабельность: 15%\n\n"
        "Использовать стандартные или задать свои?",
        parse_mode="Markdown",
        reply_markup=get_kpi_keyboard()
    )

def get_kpi_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="✅ Стандартные KPI", callback_data="kpi:default")],
        [InlineKeyboardButton(text="⚙️ Свои параметры", callback_data="kpi:custom")],
    ])
```

### Evaluation & Results

```python
@router.callback_query(F.data == "kpi:default")
async def use_default_kpi(callback: CallbackQuery, state: FSMContext) -> None:
    """Оценка со стандартными KPI"""
    await callback.answer()
    await callback.message.edit_text("⏳ Оцениваю лот...")
    
    data = await state.get_data()
    
    # Стандартные KPI из ТЗ
    kpi_params = KPIParams(
        min_yield=10.0,
        max_payback_years=10.0,
        min_profitability=15.0
    )
    
    result = await lot_evaluator.evaluate(
        address=data['address'],
        latitude=data['latitude'],
        longitude=data['longitude'],
        segment=data['segment'],
        area=data['area'],
        price=data['price'],
        deal_type=data['deal_type'],
        kpi_params=kpi_params
    )
    
    await state.set_state(EvaluationStates.showing_results)
    
    formatted = MessageFormatter.format_evaluation_result(result)
    
    await callback.message.edit_text(
        formatted,
        parse_mode="Markdown"
    )
```

## Response Format

### ВЫГОДНО ✅

```
🎯 *Результат оценки лота*

📍 *Адрес:* Москва, Ленинский пр-т 42
🏢 *Сегмент:* Офис
📐 *Площадь:* 200 м²
💰 *Цена лота:* 40,000,000 ₽
💵 *Цена за м²:* 200,000 ₽/м²

━━━━━━━━━━━━━━━━━━

📊 *Сравнение с рынком:*
📈 Медианная цена рынка: 250,000 ₽/м²
📉 Отклонение от рынка: *-20%* ✅

━━━━━━━━━━━━━━━━━━

📋 *KPI анализ:*
✅ Доходность: 12.5% (мин. 10%)
✅ Окупаемость: 8 лет (макс. 10)
✅ Рентабельность: 18% (мин. 15%)

━━━━━━━━━━━━━━━━━━

✅ *ВЕРДИКТ: ВЫГОДНО*

💡 *Рекомендация:*
Лот имеет привлекательную цену ниже рынка на 20%.
Все KPI соблюдены. Рекомендуется к приобретению.
```

### НЕ ВЫГОДНО ❌

```
🎯 *Результат оценки лота*

📍 *Адрес:* Москва, Тверская 5
🏢 *Сегмент:* Офис
📐 *Площадь:* 150 м²
💰 *Цена лота:* 60,000,000 ₽
💵 *Цена за м²:* 400,000 ₽/м²

━━━━━━━━━━━━━━━━━━

📊 *Сравнение с рынком:*
📈 Медианная цена рынка: 300,000 ₽/м²
📉 Отклонение от рынка: *+33%* ❌

━━━━━━━━━━━━━━━━━━

📋 *KPI анализ:*
❌ Доходность: 7.5% (мин. 10%)
❌ Окупаемость: 13 лет (макс. 10)
⚠️ Рентабельность: 12% (мин. 15%)

━━━━━━━━━━━━━━━━━━

❌ *ВЕРДИКТ: НЕ ВЫГОДНО*

💡 *Рекомендация:*
Цена лота выше рынка на 33%.
Не соблюдены критические KPI: доходность и окупаемость.
Рекомендуется поиск альтернативных вариантов.
```

## LotEvaluator API

```python
@dataclass
class LotEvaluationResult:
    success: bool
    verdict: str                    # "ВЫГОДНО" / "НЕ ВЫГОДНО" / "ТРЕБУЕТ АНАЛИЗА"
    lot_price: float
    lot_price_per_sqm: float
    market_median_price: float
    market_deviation: float         # Отклонение от рынка (%)
    estimated_yield: float          # Расчётная доходность (%)
    payback_years: float            # Срок окупаемости
    profitability: float            # Рентабельность (%)
    kpi_results: Dict[str, bool]    # Результаты по каждому KPI
    recommendation: str             # Текстовая рекомендация
    analogs_count: int
    error_message: str = ""

class LotEvaluator:
    async def evaluate(
        self,
        address: str,
        latitude: float,
        longitude: float,
        segment: str,
        area: float,
        price: float,
        deal_type: str,
        kpi_params: KPIParams
    ) -> LotEvaluationResult:
        """
        Оценка лота по KPI.
        
        Алгоритм:
        1. Анализ рынка (MarketAnalyzer)
        2. Расчёт отклонения от медианы
        3. Расчёт доходности (для аренды)
        4. Расчёт окупаемости
        5. Проверка KPI
        6. Формирование вердикта
        """
```

## Формулы расчёта

### Отклонение от рынка

$$\text{deviation} = \frac{\text{lot\_price} - \text{market\_median}}{\text{market\_median}} \times 100\%$$

### Доходность (годовая)

$$\text{yield} = \frac{\text{annual\_rent}}{\text{lot\_price}} \times 100\%$$

### Срок окупаемости

$$\text{payback} = \frac{\text{lot\_price}}{\text{annual\_rent}}$$

### Рентабельность

$$\text{profitability} = \frac{\text{market\_price} - \text{lot\_price}}{\text{lot\_price}} \times 100\%$$

## Тесты

```bash
# Все тесты lot_evaluation
./ci-venv/bin/python3 -m pytest tests/test_handlers_evaluation.py -v

# Тесты KPI
./ci-venv/bin/python3 -m pytest tests/test_lot_evaluator.py -v
```

### Покрытые сценарии

- ✅ Выгодный лот (все KPI пройдены)
- ✅ Невыгодный лот (KPI не пройдены)
- ✅ Кастомные KPI параметры
- ✅ Ввод через URL CIAN
- ✅ Парсинг цены в разных форматах
- ✅ Нет аналогов для сравнения
- ✅ Отмена на любом шаге
