# FSM диаграммы

Диаграммы состояний для всех FSM в боте.

## Market Analysis States

```mermaid
stateDiagram-v2
    [*] --> waiting_for_address: /market
    
    waiting_for_address --> confirming_location: Адрес введён
    waiting_for_address --> waiting_for_address: Ошибка геокодирования
    
    confirming_location --> selecting_segment: ✅ Подтвердить
    confirming_location --> waiting_for_address: ❌ Ввести заново
    
    selecting_segment --> entering_area: Сегмент выбран
    
    entering_area --> selecting_deal_type: Площадь введена
    entering_area --> entering_area: Ошибка валидации
    entering_area --> selecting_segment: ⬅️ Назад
    
    selecting_deal_type --> processing: Тип сделки выбран
    
    processing --> [*]: Результат получен
    
    note right of waiting_for_address: Ввод адреса\nВалидация длины
    note right of confirming_location: Показ карты\nПодтверждение
    note right of selecting_segment: Офис, Retail,\nСклад и др.
    note right of entering_area: Число в м²\n1-100000
    note right of selecting_deal_type: Аренда/Покупка
```

## Lot Evaluation States

```mermaid
stateDiagram-v2
    [*] --> waiting_for_address: /evaluate
    
    waiting_for_address --> confirming_location: Адрес введён
    waiting_for_address --> waiting_for_address: Ошибка
    
    confirming_location --> selecting_segment: ✅ Подтвердить
    confirming_location --> waiting_for_address: ❌ Заново
    
    selecting_segment --> entering_area: Сегмент выбран
    
    entering_area --> entering_price: Площадь введена
    entering_area --> entering_area: Ошибка
    
    entering_price --> selecting_deal_type: Цена введена
    entering_price --> entering_price: Ошибка
    entering_price --> entering_area: ⬅️ Назад
    
    selecting_deal_type --> selecting_comparison_mode: Тип выбран
    selecting_deal_type --> entering_price: ⬅️ Назад
    
    selecting_comparison_mode --> selecting_kpi_mode: Авто
    selecting_comparison_mode --> configuring_custom_params: Кастом
    selecting_comparison_mode --> selecting_deal_type: ⬅️ Назад
    
    configuring_custom_params --> selecting_kpi_mode: Параметры настроены
    
    selecting_kpi_mode --> processing: По умолчанию
    selecting_kpi_mode --> entering_custom_yield: Кастом KPI
    
    entering_custom_yield --> entering_custom_capitalization: Доходность введена
    
    entering_custom_capitalization --> processing: Капитализация введена
    
    processing --> [*]: Результат
```

## Admin States

```mermaid
stateDiagram-v2
    [*] --> main_menu: /admin
    
    main_menu --> stats: 📊 Статистика
    main_menu --> settings: ⚙️ Настройки
    main_menu --> parser: 🔧 Парсер
    main_menu --> [*]: ❌ Закрыть
    
    stats --> main_menu: ⬅️ Назад
    
    settings --> editing_radius: Радиус
    settings --> editing_yield: Доходность
    settings --> editing_capitalization: Капитализация
    settings --> main_menu: ⬅️ Назад
    
    editing_radius --> settings: Значение сохранено
    editing_yield --> settings: Значение сохранено
    editing_capitalization --> settings: Значение сохранено
    
    parser --> parser: Toggle парсер
    parser --> parser: Запустить сейчас
    parser --> main_menu: ⬅️ Назад
```

## Callback Data схема

### Market Analysis

| Callback | Описание |
|----------|----------|
| `address_confirm` | Подтверждение адреса |
| `address_reject` | Отклонение адреса |
| `seg_office` | Выбор сегмента "Офис" |
| `seg_retail` | Выбор сегмента "Retail" |
| `seg_warehouse` | Выбор сегмента "Склад" |
| `deal_rent` | Выбор аренды |
| `deal_sale` | Выбор покупки |
| `back_area` | Назад к площади |
| `market_cancel` | Отмена |
| `new_analysis` | Новый анализ |

### Lot Evaluation

| Callback | Описание |
|----------|----------|
| `eval_address_confirm` | Подтверждение адреса |
| `eval_address_reject` | Отклонение адреса |
| `eval_seg_*` | Выбор сегмента |
| `eval_deal_*` | Тип сделки |
| `eval_compare_auto` | Авто база |
| `eval_compare_custom` | Кастом база |
| `eval_kpi_default` | KPI по умолчанию |
| `eval_kpi_custom` | Кастом KPI |
| `eval_back_*` | Навигация назад |

### Admin

| Callback | Описание |
|----------|----------|
| `admin_stats` | Статистика |
| `admin_settings` | Настройки |
| `admin_parser` | Парсер |
| `admin_edit_*` | Редактирование |
| `admin_toggle_parser` | Вкл/выкл парсер |
| `admin_reload_flags` | Перезагрузка флагов |
| `admin_back_main` | Назад в меню |
| `admin_close` | Закрыть |
