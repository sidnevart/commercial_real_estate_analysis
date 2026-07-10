# Тест-харнес: видимое тестирование всех функций (начиная с `/analogs`)

> Цель: гонять тесты так, чтобы результат был виден в терминале, в отчёте
> `reports/*.md|html` и (опц.) в Telegram. Начинаем с аналогов по 3
> регрессионным адресам, плюс полный unit-сьют и проверка прокси.

## Слои

| Слой | Что | Команда | Отчёт |
|---|---|---|---|
| **L1 analogs** | Реальный `find_analogs_for_address` + `SearchTrace` по адресам | `./ci-venv/bin/python scripts/run_address_regression.py --telegram` | `reports/analog_regression_<ts>.md` + `.html` |
| **L4 unit-сьют** | Все unit-тесты (`tests/`, без e2e) + сводная таблица | `bash scripts/run_all_tests.sh` | `reports/unit_<ts>.log` |
| **L3 прокси** | Живость прокси из `proxies.txt` (TCP + HTTP + гео exit-IP) | `./ci-venv/bin/python scripts/check_proxies.py` | `reports/proxy_<ts>.md` |
| **L2 E2E Telegram** | Реальный `/market` flow по 3 адресам через Telethon | `./ci-venv/bin/python -m pytest tests/e2e/test_user_regression_addresses.py -m e2e -v -s` | ответы бота в чате + `logs/` |

## L1 — аналоги по адресам (главный)

3 регрессионных адреса пользователя лежат в `data/analog_regressions.jsonl`
(2 были там как `no_analogs_after_tier_search`/`radius_filter_removed_all`,
3-й «Люберцы, Мирный, Северина» добавлен как `manual_seed`).

```bash
# 3 адреса по умолчанию, с отчётом + отправкой сводки в Telegram (admin):
./ci-venv/bin/python scripts/run_address_regression.py --telegram

# Свои адреса:
./ci-venv/bin/python scripts/run_address_regression.py --addresses "адрес1||адрес2"

# Из реестра (последние N кейсов):
./ci-venv/bin/python scripts/run_address_regression.py --from-registry --limit 20

# Чистый кэш аналогов перед прогоном (per AGENTS «targeted reset of analog cache only»):
./ci-venv/bin/python scripts/run_address_regression.py --clean-cache --timeout 420
```

Раннер показывает на каждый адрес: геокод (coords + источник yandex/osm),
воронку пайплайна (geocode → Tier-1 CSV → Tier-2 Live CIAN → дедуп → фильтр
района → фильтр площади → …), финальное число sale/rent, время, **лог-ошибки
(root cause)**. Exit code 1 если хоть один адрес дал 0 аналогов (для Deploy Gate).

**Долгий режим:** live CIAN — до `live_search_timeout_sec` (420с) на адрес.
`--timeout` (default 420). Прогресс печатается, `Ctrl+C` → частичный отчёт.

## ⚠️ Ключевая находка: `USE_PROXIES` и мёртвые прокси

`parser/config.py` по умолчанию `USE_PROXIES=1` → `parser/chrome_singleton.py`
пускает Chrome через прокси из `parser/proxy_pool`. **Все 10 прокси в
`proxies.txt` мертвы** (TCP unreachable — см. L3) → Chrome падает с
`net::ERR_PROXY_CONNECTION_FAILED` → live-поиск CIAN не работает → `/analogs`
возвращает 0 для любого адреса. Это же причина 3 упавших тестов в
`tests/test_multipage.py` (live Chrome).

CLAUDE.md говорит «Chrome БЕЗ прокси». Чтобы live-поиск (и L1, и L2, и
`test_multipage`) заработал локально, выставьте:

```bash
USE_PROXIES=0 ./ci-venv/bin/python scripts/run_address_regression.py --timeout 420
```

С `USE_PROXIES=0` confirmed: Chrome direct спарсил 34 live-оффера CIAN по
адресу «Энтузиастов 9/2» (воронка: 34 → дедуп 34 → фильтр района 34→1 → фильтр
площади 1 → …). Чинить прокси/`USE_PROXIES` — отдельная задача (другая сессия).

## L3 — прокси

```bash
./ci-venv/bin/python scripts/check_proxies.py --jobs 5
```

Парсинг форматов делегирован в `parser.proxy_pool.list_proxies()` (поддержка
`ip:port`, `ip:port:user:pass`, `ip:port@user:pass`, `http://user:pass@ip:port`).
На каждый: TCP → HTTP через прокси к httpbin.org/ip → геолокация exit-IP.
Не падает на мёртвых, `Ctrl+C` → частичный отчёт. Exit 1 если 0 живых.

## L4 — весь unit-сьют

```bash
bash scripts/run_all_tests.sh
```

Запускает `pytest tests/ --ignore=tests/e2e -v`, печатает сводную таблицу
pass/fail/skip по test-файлам, сохраняет лог в `reports/unit_<ts>.log`.
Baseline на 2026-07-09: **903 passed, 3 failed (test_multipage, live Chrome —
прокси), 1 skipped**.

## L2 — E2E через Telegram (Telethon)

Требует:
1. Бот запущен: `python run_bot_local.py` (лучше с `USE_PROXIES=0`).
2. Сессия Telethon: `bot_data/telegram_e2e_session.session` (есть) — иначе
   `python scripts/save_telegram_session.py`.
3. Креды в `.env`: `TELEGRAM_API_ID/HASH`, `TEST_BOT_TOKEN`.

```bash
python run_bot_local.py &   # в другой вкладке
./ci-venv/bin/python -m pytest tests/e2e/test_user_regression_addresses.py -m e2e -v -s
```

Сегмент/тип сделки через env: `USER_REG_SEGMENT=office USER_REG_DEAL=sale`.
Ответы бота видны в чате с `@nedvizhka_analys_with_ai_bot`.

## Файлы

- `scripts/run_address_regression.py` — L1 раннер (reused: `AnalogSearchService`,
  `SearchTrace`, `geocode_address`, `send_results_to_tg`-style TG send).
- `scripts/check_proxies.py` — L3 (reused: `parser.proxy_pool.list_proxies`).
- `scripts/run_all_tests.sh` — L4 обёртка.
- `tests/e2e/test_user_regression_addresses.py` — L2 (reused: `FlowTester`).
- `data/analog_regressions.jsonl` — +1 строка (адрес «Северин/Мирный»).
- `reports/` — генерируемые отчёты (в `.gitignore`).
- `tests/test_proxy_pool.py` — unit прокси (другая сессия переписала под новый API).