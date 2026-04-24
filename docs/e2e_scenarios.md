# E2E Сценарии тестирования

## Обзор

Документ описывает сценарии тестирования MVP функционала Telegram бота для анализа коммерческой недвижимости.

**Обновлено:** 2026-04-23

---

## ✅ Автоматизированные E2E тесты (Telethon)

### Запуск

```bash
# Запуск всех E2E тестов
./ci-venv/bin/python -m pytest tests/e2e/test_real_flow.py -v -s

# Запуск только финансовых тестов
./ci-venv/bin/python -m pytest tests/e2e/test_real_flow.py::TestFinancialParameters -v -s
```

### Требования

1. **Бот запущен:** `python run_bot_local.py`
2. **Telethon сессия:** `bot_data/telegram_e2e_session.session`
3. **Переменные окружения:** `TELEGRAM_API_ID`, `TELEGRAM_API_HASH`, `BOT_USERNAME`

### Покрытые сценарии

| Тест | Класс | Статус |
|------|-------|--------|
| `/market` Sale | `TestRealMarketAnalysisFlow::test_full_market_flow_sale` | ✅ OK |
| `/market` Rent | `TestRealMarketAnalysisFlow::test_full_market_flow_rent` | ✅ OK |
| `/evaluate` Profitable | `TestRealLotEvaluationFlow::test_full_evaluation_profitable_lot` | ✅ OK |
| `/evaluate` Not Profitable | `TestRealLotEvaluationFlow::test_full_evaluation_not_profitable` | ✅ OK |
| `/start` | `TestRealInfoCommands::test_start_command` | ✅ OK |
| `/help` | `TestRealInfoCommands::test_help_command` | ✅ OK |
| `/analogs` | `TestRealInfoCommands::test_analogs_command` | ✅ OK |
| `/download` | `TestRealInfoCommands::test_download_command` | ✅ OK |
| Financial Profitable | `TestFinancialParameters::test_evaluate_financial_output_profitable` | ✅ OK |
| Financial Expensive | `TestFinancialParameters::test_evaluate_financial_output_expensive` | ✅ OK |

### Финансовые проверки (TestFinancialParameters)

Тесты извлекают и валидируют финансовые параметры:

| Параметр | Regex Pattern | Ожидаемое значение (profitable) |
|----------|---------------|--------------------------------|
| Доходность | `Доходность:\s+(\d+\.?\d*)%` | > 10% |
| GAP годовой | `ГАП\s*годовой:\s+([\d\s,]+)₽` | > 1,000,000 ₽ |
| Срок окупаемости | `Срок\s+окупаемости:\s+(\d+\.?\d*)\s*лет` | < 15 лет |
| Отклонение | `Отклонение.*:\s+([-+]?\d+\.?\d*)%` | < 0% (ниже рынка) |

---

## Легенда статусов

| Статус | Описание |
|--------|----------|
| ✅ OK | Сценарий проверен, работает корректно |
| ⚠️ PARTIAL | Покрыта часть веток |
| ❓ UNKNOWN | Не проверено |
| 🔧 MANUAL | Требуется ручная проверка |

---

## Предварительные условия

### Окружение
- Python 3.10+
- Активированный venv
- Настроенный `.env` файл с валидными токенами
- Запущенный бот: `python run_bot_local.py` (локально) или через Docker

### Тестовые данные
- Адрес для тестирования: "Москва, Тверская 12"
- Тестовый сегмент: Офис
- Тестовая площадь: 100 м²
- Тестовая цена (profitable): 20,000,000 ₽
- Тестовая цена (expensive): 60,000,000 ₽

---

## SCENARIO-001: Анализ рынка по адресу (`/market`)

### 1.1 Happy Path - Полный цикл анализа

**ID:** SCENARIO-001-HP
**E2E тест:** `TestRealMarketAnalysisFlow::test_full_market_flow_sale`

**Вход:**
| Шаг | Действие пользователя | Ожидаемый результат |
|-----|----------------------|---------------------|
| 1 | Отправить `/market` | Бот просит ввести адрес |
| 2 | Отправить "Москва, Тверская 12" | Бот показывает найденный адрес с кнопками "✅ Да" / "🔄 Ввести заново" |
| 3 | Нажать "✅ Да, верно" | Бот показывает выбор сегмента (Офис, Стрит-ритейл, Склад, Земля, Другое) |
| 4 | Нажать "Офис" | Бот просит ввести площадь |
| 5 | Отправить "100" | Бот показывает выбор типа сделки (Аренда/Покупка) |
| 6 | Нажать "Покупка" | Бот показывает индикатор загрузки, затем результат анализа |
| 7 | Проверить результат | Должен содержать: медианную цену, мин/макс, оценочную стоимость |

**Вывод:**
```
📊 Результат анализа рынка

📍 Адрес: Тверская улица, 12, Москва
📦 Сегмент: Офис
📐 Площадь: 100 м²
🏷️ Тип сделки: Покупка

💰 Медианная цена: 25 000 ₽/м²
📉 Минимум: 18 000 ₽/м²
📈 Максимум: 35 000 ₽/м²

🎯 Оценочная стоимость: 12 500 000 ₽
📊 GAP (годовой): 12 500 000 ₽
📊 GAP (месячный): 1 041 667 ₽

📈 Найдено аналогов: 15
```

**Покрытие:**
| Тип | Статус | Файл/Команда |
|-----|--------|--------------|
| unit | ✅ | `tests/test_market_analyzer.py::TestMarketAnalyzer` |
| unit | ✅ | `tests/test_geocoder.py::TestGeocoderService` |
| script | ✅ | `python scripts/check_market_analysis.py` |
| manual | 🔧 | Требуется проверка в боте |

**Статус:** ⚠️ PARTIAL (unit + script покрыты, ручная проверка требуется)

---

### 1.2 Негативный сценарий - Некорректный адрес

**ID:** SCENARIO-001-NEG-ADDR

**Вход:**
| Шаг | Действие | Ожидаемый результат |
|-----|----------|---------------------|
| 1 | Отправить `/market` | Бот просит ввести адрес |
| 2 | Отправить "абракадабра" | Сообщение об ошибке геокодирования, предложение ввести заново |

**Покрытие:**
| Тип | Статус | Файл/Команда |
|-----|--------|--------------|
| unit | ✅ | `tests/test_geocoder.py::TestGeocoderService::test_geocode_empty_address` |
| manual | 🔧 | Требуется проверка |

**Статус:** ⚠️ PARTIAL

---

### 1.3 Негативный сценарий - Некорректная площадь

**ID:** SCENARIO-001-NEG-AREA

**Вход:**
| Шаг | Действие | Ожидаемый результат |
|-----|----------|---------------------|
| 1-3 | Дойти до ввода площади | Бот просит ввести площадь |
| 4 | Отправить "abc" | Сообщение "Введите число" |
| 5 | Отправить "-100" | Сообщение "Площадь должна быть положительной" |

**Покрытие:**
| Тип | Статус | Файл/Команда |
|-----|--------|--------------|
| unit | ❓ | Нет тестов для handlers |
| manual | 🔧 | Требуется проверка |

**Статус:** ❓ UNKNOWN

---

### 1.4 Отмена диалога

**ID:** SCENARIO-001-CANCEL

**Вход:**
| Шаг | Действие | Ожидаемый результат |
|-----|----------|---------------------|
| 1 | Начать `/market` | Диалог начат |
| 2 | Отправить `/cancel` | Сообщение "Диалог отменён", сброс состояния |

**Покрытие:**
| Тип | Статус | Файл/Команда |
|-----|--------|--------------|
| unit | ❓ | Нет тестов для FSM |
| manual | 🔧 | Требуется проверка |

**Статус:** ❓ UNKNOWN

---

## SCENARIO-002: Оценка лота (`/evaluate`)

### 2.1 Happy Path - Быстрая оценка с дефолтными KPI

**ID:** SCENARIO-002-HP

**Вход:**
| Шаг | Действие | Ожидаемый результат |
|-----|----------|---------------------|
| 1 | Отправить `/evaluate` | Бот просит ввести адрес |
| 2 | Отправить "Москва, Новый Арбат 10" | Бот подтверждает адрес |
| 3 | Нажать "✅ Да" | Бот просит выбрать сегмент |
| 4 | Нажать "Офис" | Бот просит ввести площадь |
| 5 | Отправить "300" | Бот просит ввести цену покупки |
| 6 | Отправить "30000000" | Бот показывает опции KPI |
| 7 | Нажать "Использовать стандартные" | Бот выполняет анализ и показывает вердикт |

**Вывод:**
```
📋 Оценка лота

📍 Адрес: Новый Арбат, 10, Москва
📐 Площадь: 300 м²
💰 Цена: 30 000 000 ₽

---

📊 Результаты KPI:

✅ Доходность: 30.0% (мин. 10%)
✅ Окупаемость: 3.3 года (макс. 15 лет)
✅ Отклонение от рынка: -5% (макс. 0%)
✅ Капитализация: 28.5% (мин. 10%)

---

🎯 ВЕРДИКТ: ✅ ВЫГОДНО

💡 Цена отсечки: 90 000 000 ₽
(максимальная цена при которой лот остаётся выгодным)

📝 Рекомендация: Объект проходит по основным KPI и рекомендован к покупке.
```

**Покрытие:**
| Тип | Статус | Файл/Команда |
|-----|--------|--------------|
| unit | ✅ | `tests/test_lot_evaluator.py::TestLotEvaluator` |
| unit | ✅ | `tests/test_lot_evaluator.py::TestEvaluateKPI` |
| unit | ✅ | `tests/test_lot_evaluator.py::TestCalculateCutoffPrice` |
| script | ✅ | `python scripts/check_lot_evaluation.py --profitable` |
| manual | 🔧 | Требуется проверка в боте |

**Статус:** ⚠️ PARTIAL

---

### 2.2 Кастомизация KPI

**ID:** SCENARIO-002-KPI

**Вход:**
| Шаг | Действие | Ожидаемый результат |
|-----|----------|---------------------|
| 6 | После ввода цены | Бот показывает опции KPI |
| 7 | Нажать "Настроить параметры" | Меню редактирования KPI |
| 8 | Нажать "📈 Мин. доходность" | Запрос нового значения |
| 9 | Отправить "15" | Подтверждение, возврат к меню |
| 10 | Нажать "✅ Готово" | Расчёт с новыми порогами |

**Покрытие:**
| Тип | Статус | Файл/Команда |
|-----|--------|--------------|
| unit | ✅ | `tests/test_lot_evaluator.py::TestKPIThresholds` |
| manual | 🔧 | Требуется проверка |

**Статус:** ⚠️ PARTIAL

---

### 2.3 Невыгодный лот

**ID:** SCENARIO-002-NEG

**Условия:** высокая цена, низкая рыночная стоимость

| Параметр | Значение |
|----------|----------|
| Цена | 100 000 000 ₽ |
| Площадь | 100 м² |
| Рынок | 50 000 ₽/м² |

**Вывод:**
```
🎯 ВЕРДИКТ: ❌ НЕ ВЫГОДНО

📊 Результаты KPI:
❌ Доходность: 1.2% (мин. 10%)
❌ Окупаемость: 83 года (макс. 15 лет)
❌ Отклонение от рынка: +100% (макс. 0%)
```

**Покрытие:**
| Тип | Статус | Файл/Команда |
|-----|--------|--------------|
| unit | ✅ | `tests/test_lot_evaluator.py::TestEvaluateKPI::test_evaluate_kpi_all_fail` |
| script | ✅ | `python scripts/check_lot_evaluation.py --not-profitable` |

**Статус:** ✅ OK

---

## SCENARIO-003: Админ-панель (`/admin`)

### 3.1 Просмотр статистики

**ID:** SCENARIO-003-STATS

**Вход:**
| Шаг | Действие | Ожидаемый результат |
|-----|----------|---------------------|
| 1 | Отправить `/admin` | Главное меню админки |
| 2 | Нажать "📊 Статистика" | Показ статистики бота |

**Вывод:**
```
📊 Статистика бота

👥 Подписчиков: 125
📅 Анализов за сегодня: 23
🕐 Последняя активность: 5 мин назад

🔄 Парсер: ✅ Активен
⏰ Планировщик: ✅ Активен
```

**Покрытие:**
| Тип | Статус | Файл/Команда |
|-----|--------|--------------|
| unit | ❓ | Нет тестов |
| manual | 🔧 | Требуется проверка |

**Статус:** ❓ UNKNOWN

---

### 3.2 Управление парсером

**ID:** SCENARIO-003-PARSER

**Вход:**
| Шаг | Действие | Ожидаемый результат |
|-----|----------|---------------------|
| 1 | Открыть `/admin` | Главное меню |
| 2 | Нажать "⚙️ Настройки" | Меню настроек |
| 3 | Нажать "🔄 Парсер" | Текущий статус + кнопки вкл/выкл |
| 4 | Нажать "⏸️ Выключить" | Сообщение "Парсер отключён" |

**Покрытие:**
| Тип | Статус | Файл/Команда |
|-----|--------|--------------|
| unit | ✅ | `tests/test_feature_flags.py::TestShortcuts::test_toggle_parser` |
| script | ✅ | `python scripts/check_feature_flags.py --toggle parser_enabled` |
| manual | 🔧 | Требуется проверка |

**Статус:** ⚠️ PARTIAL

---

### 3.3 Доступ без прав

**ID:** SCENARIO-003-NOAUTH

**Предусловие:** пользователь не в списке ADMIN_USER_IDS

| Шаг | Действие | Ожидаемый результат |
|-----|----------|---------------------|
| 1 | Отправить `/admin` | Сообщение "Доступ запрещён" |

**Покрытие:**
| Тип | Статус | Файл/Команда |
|-----|--------|--------------|
| unit | ❓ | Нет тестов |
| manual | 🔧 | Требуется проверка |

**Статус:** ❓ UNKNOWN

---

## SCENARIO-004: Feature Flags

### 4.1 Проверка флагов

**ID:** SCENARIO-004-FLAGS

**Покрытие:**
| Тип | Статус | Файл/Команда |
|-----|--------|--------------|
| unit | ✅ | `tests/test_feature_flags.py::TestFeatureFlags` |
| unit | ✅ | `tests/test_feature_flags.py::TestIsDisabled` |
| unit | ✅ | `tests/test_feature_flags.py::TestReload` |
| unit | ✅ | `tests/test_feature_flags.py::TestMVPFlags` |
| script | ✅ | `python scripts/check_feature_flags.py` |

**Статус:** ✅ OK

---

### 4.2 LOCAL_MODE

**ID:** SCENARIO-004-LOCAL

**Вход:**
```bash
export LOCAL_MODE=true
python run_bot_local.py
```

**Ожидаемое поведение:**
| Проверка | Ожидаемый результат |
|----------|---------------------|
| Парсер | Отключён автоматически |
| Планировщик | Отключён автоматически |
| Команды бота | Работают |
| Геокодирование | Работает (Yandex API) |

**Покрытие:**
| Тип | Статус | Файл/Команда |
|-----|--------|--------------|
| unit | ✅ | `tests/test_feature_flags.py::TestFeatureFlags::test_env_override` |
| manual | 🔧 | Требуется проверка |

**Статус:** ⚠️ PARTIAL

---

## SCENARIO-005: Геокодирование

### 5.1 Yandex Geocoder

**ID:** SCENARIO-005-YANDEX

**Покрытие:**
| Тип | Статус | Файл/Команда |
|-----|--------|--------------|
| unit | ✅ | `tests/test_geocoder.py::TestYandexGeocoder` |

**Статус:** ✅ OK

---

### 5.2 OSM Fallback

**ID:** SCENARIO-005-OSM

**Покрытие:**
| Тип | Статус | Файл/Команда |
|-----|--------|--------------|
| unit | ✅ | `tests/test_geocoder.py::TestOSMGeocoder` |

**Статус:** ✅ OK

---

### 5.3 Кэширование

**ID:** SCENARIO-005-CACHE

**Покрытие:**
| Тип | Статус | Файл/Команда |
|-----|--------|--------------|
| unit | ✅ | `tests/test_geocoder.py::TestGeocoderService::test_geocode_caching` |
| unit | ✅ | `tests/test_geocoder.py::TestGeocoderService::test_clear_cache` |

**Статус:** ✅ OK

---

## Сводка покрытия

### По сценариям

| ID | Название | Статус |
|----|----------|--------|
| SCENARIO-001-HP | Анализ рынка Happy Path | ⚠️ PARTIAL |
| SCENARIO-001-NEG-ADDR | Некорректный адрес | ⚠️ PARTIAL |
| SCENARIO-001-NEG-AREA | Некорректная площадь | ❓ UNKNOWN |
| SCENARIO-001-CANCEL | Отмена диалога | ❓ UNKNOWN |
| SCENARIO-002-HP | Оценка лота Happy Path | ⚠️ PARTIAL |
| SCENARIO-002-KPI | Кастомизация KPI | ⚠️ PARTIAL |
| SCENARIO-002-NEG | Невыгодный лот | ✅ OK |
| SCENARIO-003-STATS | Статистика админки | ❓ UNKNOWN |
| SCENARIO-003-PARSER | Управление парсером | ⚠️ PARTIAL |
| SCENARIO-003-NOAUTH | Доступ без прав | ❓ UNKNOWN |
| SCENARIO-004-FLAGS | Feature Flags | ✅ OK |
| SCENARIO-004-LOCAL | LOCAL_MODE | ⚠️ PARTIAL |
| SCENARIO-005-YANDEX | Yandex Geocoder | ✅ OK |
| SCENARIO-005-OSM | OSM Fallback | ✅ OK |
| SCENARIO-005-CACHE | Кэширование | ✅ OK |
| SCENARIO-006-FLOW | Сложные МО-адреса (полный flow) | ✅ OK |
| SCENARIO-006-SMOKE | Smoke simple_moscow (регрессия) | ✅ OK |
| SCENARIO-006-RADIUS | Верификация офферов в радиусе | ✅ OK |

### Итого

- ✅ OK: 8 сценариев
- ⚠️ PARTIAL: 6 сценариев
- ❓ UNKNOWN: 4 сценария

---

## Чек-лист перед деплоем

- [x] Unit-тесты для core модулей
- [x] Проверочные скрипты созданы
- [ ] Все Happy Path сценарии проверены вручную
- [ ] Обработка ошибок проверена
- [ ] Отмена диалогов `/cancel` работает
- [ ] Существующий функционал не сломан
- [ ] Логи пишутся корректно
- [ ] Память не утекает при длительной работе
- [ ] Геокодер использует кэш
- [ ] Админка доступна только админам

---

## Команды для тестирования

### Unit-тесты

```bash
# Все тесты
pytest tests/ -v

# Только MVP модули
pytest tests/test_feature_flags.py tests/test_geocoder.py tests/test_market_analyzer.py tests/test_lot_evaluator.py -v

# С покрытием
pytest tests/ -v --cov=core --cov-report=html
```

### Проверочные скрипты

```bash
# Feature Flags
python scripts/check_feature_flags.py

# Анализ рынка
python scripts/check_market_analysis.py
python scripts/check_market_analysis.py --address "Москва, Арбат 10" --segment retail --area 200

# Оценка лота
python scripts/check_lot_evaluation.py
python scripts/check_lot_evaluation.py --profitable
python scripts/check_lot_evaluation.py --not-profitable
```

---

---

## SCENARIO-006: Сложные адреса Московской области (`/market`)

Параметризованный E2E-прогон 24 адресов МО из корпуса `tests/fixtures/mo_address_corpus.yaml`
через реального бота. Покрывает три группы:
- `simple_moscow` — простые московские адреса (регрессия).
- `mo_go_village` — городские округа + деревни/посёлки.
- `borderline` — СНТ/ДНП/хутор, адреса без явного г.о.

### Запуск

```bash
# Локально (бот должен быть запущен: python run_bot_local.py)
./ci-venv/bin/python -m pytest tests/e2e/test_complex_addresses.py -m e2e -v -s

# Подмножество по группе
CORPUS_GROUP=mo_go_village ./ci-venv/bin/python -m pytest tests/e2e/test_complex_addresses.py -m e2e -v -s

# Конкретные ID адресов
CORPUS_IDS=mogv-01,bl-01 ./ci-venv/bin/python -m pytest tests/e2e/test_complex_addresses.py -m e2e -v -s

# Через GitHub Actions (workflow_dispatch)
gh workflow run e2e-complex-addresses.yml -f limit=5 -f group=all
gh workflow run e2e-complex-addresses.yml -f limit=3 -f group=mo_go_village
gh workflow run e2e-complex-addresses.yml -f ids=mogv-01,mogv-02,bl-03
```

### 6.1 Полный flow для одного адреса

**ID:** SCENARIO-006-FLOW
**E2E тест:** `TestComplexAddressMarketFlow::test_market_flow_responds[<corpus-id>]`

**Предусловие:** Флаг `mo_address_normalization_v2: true` в `config.yaml`.

| Шаг | Действие | Ожидаемый результат |
|-----|----------|---------------------|
| 1 | `/market` | Бот просит ввести адрес |
| 2 | Отправить адрес из корпуса (напр. `Московская область, городской округ Балашиха, деревня Пуршево`) | Бот показывает геометку с кнопками подтверждения |
| 3 | Нажать "Это правильный адрес" (если появилась) | Бот показывает выбор сегмента |
| 4 | Нажать сегмент из корпуса (напр. `Офис`) | Бот просит ввести площадь |
| 5 | Отправить площадь (напр. `130`) | Бот показывает выбор типа сделки |
| 6 | Нажать тип сделки (напр. `Аренда`) | Бот запускает анализ |
| 7 | Дождаться ответа (до 90 с) | Ответ содержит ключевые слова: аналог / предложен / рынок / цена / м² / ₽ |

**Утверждения:**
- Бот отвечает на каждом шаге (нет зависания).
- Финальное сообщение содержит результат анализа, а не ошибку.

**Покрытие:**

| Тип | Статус | Файл/Команда |
|-----|--------|--------------|
| e2e | ✅ | `tests/e2e/test_complex_addresses.py::TestComplexAddressMarketFlow` |
| unit | ✅ | `tests/test_geocoder_mo_extended.py` (нормализация) |
| unit | ✅ | `tests/test_address_corpus_schema.py` (схема корпуса) |

**Статус:** ✅ OK (workflow `e2e-complex-addresses.yml`, ручной запуск)

---

### 6.2 Smoke-тест простых московских адресов

**ID:** SCENARIO-006-SMOKE
**E2E тест:** `TestSimpleMoscowSmoke::test_bot_responds[<corpus-id>]`

Быстрая проверка, что правки МО-нормализации не сломали обычные московские адреса.
Прогоняет только группу `simple_moscow` (6 адресов), проверяет только первый ответ бота на `/market`.

**Покрытие:**

| Тип | Статус | Файл/Команда |
|-----|--------|--------------|
| e2e | ✅ | `tests/e2e/test_complex_addresses.py::TestSimpleMoscowSmoke` |

**Статус:** ✅ OK

---

### 6.3 Верификация офферов в радиусе (оффлайн)

**ID:** SCENARIO-006-RADIUS

Офлайн-проверка: через `scripts/verify_address_corpus.py` сверяем параметры CIAN URL,
которые строит бот, с эталонными `reference_urls` в корпусе. Использует haversine — никакого
браузера/Chrome не нужно.

```bash
# Baseline
./ci-venv/bin/python scripts/verify_address_corpus.py --limit 5 --verbose

# Полный прогон, записать отчёт
./ci-venv/bin/python scripts/verify_address_corpus.py --output data/address_verification.jsonl

# Dry-run (только нормализация, без live CIAN поиска)
./ci-venv/bin/python scripts/verify_address_corpus.py --dry-run --verbose
```

**Отчёт:** `data/address_verification.jsonl` (в `.gitignore`, артефакт CI в `e2e-complex-addresses.yml`).

**Покрытие:**

| Тип | Статус | Файл/Команда |
|-----|--------|--------------|
| script | ✅ | `scripts/verify_address_corpus.py` |
| unit | ✅ | `tests/test_cian_reference_parser.py` |

**Статус:** ✅ OK

---

### Сводка по корпусу

| Группа | Адресов | Пример |
|--------|---------|--------|
| `simple_moscow` | 6 | `Москва, Тверская улица, 12` |
| `mo_go_village` | 10 | `Московская область, городской округ Балашиха, деревня Пуршево` |
| `borderline` | 8 | `Московская область, Истринский район, СНТ Маяк` |

Полный корпус: `tests/fixtures/mo_address_corpus.yaml`.

---

## Следующие шаги

1. Добавить тесты для bot/handlers (FSM, callbacks)
2. Добавить интеграционные тесты с реальным геокодером
3. Провести ручное тестирование UNKNOWN сценариев
4. Обновить статусы после ручной проверки
5. После включения `mo_address_normalization_v2: true` на проде — прогнать `SCENARIO-006-FLOW` и обновить статус в таблице ниже
