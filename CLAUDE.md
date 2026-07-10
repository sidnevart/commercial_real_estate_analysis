# Commercial Real Estate Analysis Bot

> Telegram-бот для анализа коммерческой недвижимости на торгах с автоматической оценкой и поиском аналогов.

## ⚡ Важные принципы

1. **Старый проект — эталон:** `/Users/artemsidnev/Documents/Projects/ГОША ПРОЕКТ/commercial_real_estate_analysis_olddd/` — всегда сверяйся с ним при написании кода для парсинга, Chrome, драйверов
2. **Chrome через прокси** — `parser/chrome_singleton.py` использует авторизованные прокси (proxy-market, CIAN-specific) через `parser/chrome_proxy.py` (MV3 proxy-auth extension primary, pproxy-forwarder fallback). torgi_async тоже через `parser/proxy_pool.py`. Переключатель: env `USE_PROXIES` (по умолч. 1), `CHROME_PROXY_MODE` (auto/extension/forwarder/none). Прокси-файл `proxies.txt` (gitignored), формат `ip:port@user:pass`.
3. **Один Chrome на всё приложение** — `parser/chrome_singleton.py` (ChromeSingleton), lazy init; headless=new (`CIAN_HEADLESS=true`), Xvfb — опц. fallback
4. **SQLite кэш аналогов** — `parser/offers_cache.py` (OffersCache), TTL 24h, БД: `data/offers_cache.db`
5. **5 пользователей, ~15 запросов/день** — не нужны pool'ы, очереди, сложная инфра
6. **Сервер:** 192.168.10.122 (user `n8n`), `/opt/commercial_real_estate/` (по итогам разведки), сервис `cre-bot.service`

## 📊 Статус проекта

**Последнее обновление:** 2026-03-05

| Компонент | Статус | Примечания |
|-----------|--------|------------|
| `/market` | ✅ Работает | Анализ рынка sale/rent |
| `/evaluate` | ✅ Работает | Оценка лота с KPI |
| `/analogs` | ✅ Работает | Быстрый поиск аналогов |
| `/download` | ✅ Работает | Скачивание аналогов в Excel |
| Live CIAN Search | ✅ Работает | Multi-page + Tab-based, 80 офферов/район |
| Финансовые расчёты | ✅ Исправлено | Yield, GAP, Payback, Капитализация |

## 🏗️ Архитектура

```
commercial_real_estate_analysis/
├── bot/                    # Telegram бот (aiogram 3.24.0)
│   ├── telegram_bot.py     # Главный класс RealEstateBot
│   ├── bot_service.py      # Сервис-обёртка с semaphore
│   ├── message_formatter.py # Форматирование сообщений
│   ├── analog_search.py    # Поиск аналогов
│   └── handlers/           # FSM-хендлеры
│       ├── market_analysis.py   # /market — анализ рынка
│       ├── lot_evaluation.py    # /evaluate — оценка лота
│       └── admin.py             # /admin — панель администратора
│
├── core/                   # Бизнес-логика
│   ├── config.py           # Загрузка config.yaml
│   ├── feature_flags.py    # Управление фича-флагами
│   ├── models.py           # Доменные модели (Lot, Offer)
│   ├── geocoder.py         # Яндекс-геокодер
│   ├── market_analyzer.py  # Анализ рынка (all_analogs для rent+sale)
│   ├── lot_evaluator.py    # Оценка лота по KPI (исправлен yield)
│   └── database.py         # SQLite обёртка
│
├── parser/                 # CIAN парсер
│   ├── chrome_singleton.py # Один Chrome на всё приложение (через прокси + headless=new)
│   ├── chrome_proxy.py     # MV3 proxy-auth extension / pproxy forwarder для Chrome
│   ├── cian_parser_v2.py   # Selenium парсер (принимает внешний driver)
│   ├── live_analog_search.py # Live поиск на CIAN через ChromeSingleton
│   ├── offers_cache.py     # SQLite кэш аналогов (TTL 24ч)
│   ├── google_sheets.py    # Google Sheets + CSV fallback
│   └── scheduler_v2.py     # Планировщик задач
│
├── tests/                  # Pytest тесты
│   ├── conftest.py         # Фикстуры
│   └── e2e/                # E2E тесты (Telethon)
│       ├── conftest.py     # E2E фикстуры (flow_client, bot_entity)
│       └── test_real_flow.py # Реальные тесты через Telegram API
│
├── bot_data/               # Сессии, подписчики
│   └── telegram_e2e_session.session # Сохранённая Telethon сессия
│
└── config.yaml             # Конфигурация
```

## 🔑 Ключевые файлы

| Файл | Описание |
|------|----------|
| `bot/telegram_bot.py` | Класс `RealEstateBot` — инициализация, setup handlers |
| `bot/handlers/lot_evaluation.py` | FSM для `/evaluate` — 12 состояний |
| `bot/handlers/shared.py` | Semaphore(2) для тяжёлых операций |
| `bot/analog_search.py` | Двухуровневый поиск: CSV → Live CIAN |
| `core/market_analyzer.py` | `all_analogs` содержит sale+rent для расчёта yield |
| `core/lot_evaluator.py` | Финансовые расчёты: yield, GAP, payback, капитализация |
| `parser/chrome_singleton.py` | ChromeSingleton — один Chrome, lazy init, через прокси (chrome_proxy.py), headless=new |
| `parser/chrome_proxy.py` | MV3 proxy-auth extension + pproxy forwarder (apply_proxy_to_options) |
| `parser/proxy_pool.py` | Универсальный парсинг прокси (ip:port@user:pass), ротация, get()/get_raw() |
| `parser/live_analog_search.py` | Live поиск: OffersCache(24h) → Chrome → CIAN |
| `parser/offers_cache.py` | SQLite кэш с search_key MD5, TTL 24ч |
| `parser/cian_parser_v2.py` | Парсер CIAN (driver= внешний от singleton) |

## 🚀 Команды

### Запуск

```bash
# Production (группа + парсер)
python run_bot.py

# Локальное тестирование (личный чат, без парсера)
python run_bot_local.py
```

## 🎯 FSM-состояния

### /market (MarketAnalysisStates)
1. `waiting_for_address` — ввод адреса
2. `confirming_location` — подтверждение геометки
3. `selecting_segment` — выбор сегмента
4. `entering_area` — ввод площади
5. `selecting_deal_type` — аренда/покупка
6. `processing` — выполнение анализа

### /evaluate (LotEvaluationStates)
1. `waiting_for_address` — ввод адреса
2. `confirming_location` — подтверждение геометки
3. `selecting_segment` — выбор сегмента
4. `entering_area` — ввод площади
5. `entering_price` — ввод цены
6. `selecting_deal_type` — аренда/покупка
7. `selecting_comparison_mode` — auto/custom база
8. `selecting_kpi_mode` — стандартные/кастомные KPI
9. `processing` — выполнение оценки

## 📋 Coding Conventions

- **Async/await** везде для I/O операций
- **Type hints** обязательны для публичных функций
- **Docstrings** в Google-стиле
- **Тесты** в `tests/`, именование `test_*.py`
- **Логирование** через `logging.getLogger(__name__)`

## 🔧 Feature Flags

| Флаг | По умолчанию | Описание |
|------|--------------|----------|
| `parser_enabled` | `True` | CIAN парсер |
| `scheduler_enabled` | `True` | Планировщик |
| `private_chat_mode` | `False` | Тестирование в личном чате |
| `test_mode` | `False` | Мок GPT вместо реального API |
| `local_mode` | `False` | Отключает парсер/планировщик |
| `debug_mode` | `False` | Расширенное логирование |

## 🧪 Тестирование

### E2E Тесты (Telethon)

```bash
# Запуск E2E тестов
./ci-venv/bin/python -m pytest tests/e2e/test_real_flow.py -v -s

# Требования:
# 1. Бот должен быть запущен (run_bot_local.py)
# 2. Сессия Telethon: bot_data/telegram_e2e_session.session
# 3. Переменные: TELEGRAM_API_ID, TELEGRAM_API_HASH, BOT_USERNAME
```

### Unit-тесты

```bash
# Все unit-тесты
./ci-venv/bin/python -m pytest tests/ -v --ignore=tests/e2e

# С покрытием
pytest tests/ -v --cov=bot --cov=core --cov-report=html
```

## 💰 Финансовые формулы (ВАЖНО!)

### Исправленные расчёты (2025-01-29)

**Проблема:** `yield = 0%` потому что rent-аналоги не передавались в evaluator.

**Решение:** В `market_analyzer.py` добавлено поле `all_analogs` с sale+rent аналогами.

```python
# core/market_analyzer.py - analyze()
result.all_analogs = all_analogs  # Сохраняем ВСЕ аналоги (sale + rent)

# core/lot_evaluator.py - _calculate_lot_metrics()
all_analogs = getattr(market_result, 'all_analogs', [])
rent_analogs = [a for a in all_analogs if a.deal_type == 'rent']
# Теперь rent_analogs содержит арендные предложения для расчёта yield
```

### Формулы

| Показатель | Формула |
|------------|---------|
| Цена за м² | `lot_price / lot_area` |
| Доходность (Yield) | `(median_rent × 12) / price_per_sqm × 100%` |
| GAP годовой | `median_rent × lot_area × 12` |
| Срок окупаемости | `price_per_sqm / (median_rent × 12)` |
| Капитализация | `lot_price / market_price × 100%` |

### Тестовый кейс

```
Вход:
- Адрес: Москва, Тверская 12
- Площадь: 100 м²
- Цена: 20,000,000 ₽ (200,000 ₽/м²)
- Медиана аренды: ~3,333 ₽/м²/мес

Ожидаемый результат:
- Доходность: ~20%
- GAP годовой: ~4,000,000 ₽
- Срок окупаемости: ~5 лет
```

## 📚 Документация

- `docs/architecture.md` — архитектура системы
- `docs/domain.md` — доменная модель, формулы
- `docs/api_flows.md` — диаграммы диалогов
- `docs/e2e_scenarios.md` — тестовые сценарии

## ⚠️ Известные особенности

1. **HTML в Telegram:** Символы `<` и `>` в тексте заменены на Unicode `˂` и `˃`
2. **GPT в test_mode:** Возвращает mock-ответ, не вызывает реальный API
3. **CSV Fallback:** Если Google Sheets недоступен, данные читаются из `cian_sale_all.csv` и `cian_rent_all.csv`
4. **lot_uuid обязателен:** В dataclass `Offer` это required поле, при создании из CSV нужен `lot_uuid=row.get('UUID лота', '')`
