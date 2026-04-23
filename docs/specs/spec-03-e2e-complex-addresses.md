# SPEC-03 — E2E-тесты сложных адресов МО через Telethon

- **Статус:** draft — на ревью
- **Автор:** @sidnevart (с помощью Claude)
- **Зависимости:** SPEC-01 (корпус + `parse_reference_url`) и SPEC-02 (нормализация) должны быть смержены до реализации
- **Есть прод-эффект:** нет напрямую (только новый тестовый модуль + отдельный manual workflow)

## 1. Проблема

Текущие E2E (`tests/e2e/test_real_flow.py`, `test_office_flow.py`) прогоняют несколько захардкоженных адресов Москвы. Сложные МО-адреса не покрыты. Пользователь просит:

> разные адреса сложные стоит прогнать в процессе e2e тестирования прямо в боте

После SPEC-02 прод-нормализация включена за флагом. Нужен способ:
1. Запускать корпус из SPEC-01 через реального бота.
2. Верифицировать, что офферы, которые бот показывает пользователю, действительно есть в радиусе от адреса (сверка с эталонной CIAN map/list URL).
3. Запускать это по кнопке — без ночного cron, как согласовано.

## 2. Цель

1. Новый тестовый модуль `tests/e2e/test_complex_addresses.py`, параметризованный по YAML-корпусу.
2. Helper `assert_offers_match_cian_reference` в `tests/e2e/conftest.py`, переиспользующий `parse_reference_url` из SPEC-01.
3. Отдельный workflow `.github/workflows/e2e-complex-addresses.yml` — **только manual trigger** (`workflow_dispatch`), без cron.
4. Обновление `docs/e2e_scenarios.md` — SCENARIO-006.

## 3. Не-цель

- Не меняем существующие E2E-тесты.
- Не добавляем cron/ночной запуск (решено: только manual).
- Не запускаем E2E в основном CI (`ci.yml`).
- Не парсим реальную CIAN map через Chrome — верификация offline, через `parse_reference_url` + haversine (как в SPEC-01).

## 4. Решение

### 4.1 Новый тестовый модуль

**Файл:** `tests/e2e/test_complex_addresses.py`

**Структура:**

```python
import pytest
from pathlib import Path
import yaml
from tests.e2e.test_real_flow import FlowTester  # переиспользуем
from tests.e2e.conftest import assert_offers_match_cian_reference

CORPUS_PATH = Path("tests/fixtures/mo_address_corpus.yaml")

def load_corpus():
    with open(CORPUS_PATH) as f:
        return yaml.safe_load(f)["entries"]

@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize("entry", load_corpus(), ids=lambda e: e["id"])
class TestComplexAddresses:
    async def test_market_flow_for_address(self, telegram_client, bot_entity, entry):
        """Прогон /market по каждому адресу корпуса, сверка с эталоном."""
        if _should_skip(entry):
            pytest.skip(entry.get("notes", "skipped"))

        tester = FlowTester(telegram_client, bot_entity, test_name=entry["id"])
        await tester.run_market_flow(
            address=entry["address"],
            segment=entry["segment"],
            area=entry["area_range"][0] + 10,
            deal_type=entry["deal_type"],
        )

        offers = tester.collect_offers_from_final_response()
        primary_ref = next(r for r in entry["reference_urls"] if r.get("primary"))
        await assert_offers_match_cian_reference(
            offers,
            reference_url=primary_ref["url"],
            expected_min_offers=entry["expected_min_offers"],
        )
```

**Фильтры запуска через pytest-маркеры и env:**

```bash
# Локально весь корпус
pytest tests/e2e/test_complex_addresses.py -m e2e -v

# Через env — подмножество
CORPUS_GROUP=mo_go_village pytest tests/e2e/test_complex_addresses.py -m e2e -v
CORPUS_LIMIT=5 pytest tests/e2e/test_complex_addresses.py -m e2e -v
CORPUS_IDS=mo-go-village-01,mo-snt-01 pytest tests/e2e/test_complex_addresses.py -m e2e -v
```

Реализация фильтрации — в `load_corpus()`: читает env, фильтрует список.

### 4.2 Helper в conftest

**Файл:** `tests/e2e/conftest.py` — добавляем.

```python
async def assert_offers_match_cian_reference(
    offers: list,                  # список с {"address": ..., "lat": ..., "lon": ...}
    reference_url: str,
    expected_min_offers: int,
    strict_params: bool = True,
):
    """
    Сверяет офферы, показанные ботом, с эталонной CIAN URL.
    Переиспользует scripts.lib.cian_reference.parse_reference_url из SPEC-01.
    """
    from scripts.lib.cian_reference import parse_reference_url
    from parser.geo_utils import haversine

    target = parse_reference_url(reference_url)

    # 1. Количество
    assert len(offers) >= expected_min_offers, (
        f"Ожидали ≥{expected_min_offers} офферов, получили {len(offers)}"
    )

    # 2. Радиус
    out_of_radius = [
        o for o in offers
        if haversine(target.center_lat, target.center_lon, o["lat"], o["lon"]) > target.radius_km * 1.2
    ]
    assert not out_of_radius, (
        f"{len(out_of_radius)} офферов вне радиуса {target.radius_km:.2f} км от эталона: "
        f"{[o['address'] for o in out_of_radius[:3]]}"
    )
```

**Почему `radius_km * 1.2`:** эталон — map с zoom, сверка грубая. 20% допуска — чтобы не ловить флаки из-за rounding.

**Где брать координаты оффера:** `FlowTester.collect_offers_from_final_response()` парсит финальное сообщение бота — текст содержит адреса. Для координат дергается `core.geocoder.geocode_address_for_distance` (та же функция, что в `bot/analog_search.py:1060`). В helper это прячется.

### 4.3 Workflow manual-only

**Файл:** `.github/workflows/e2e-complex-addresses.yml`

```yaml
name: E2E complex addresses (manual)

on:
  workflow_dispatch:
    inputs:
      limit:
        description: "Сколько адресов прогнать (0 = все)"
        required: false
        default: "5"
      group:
        description: "Фильтр по группе (simple_moscow | mo_go_village | borderline | all)"
        required: false
        default: "all"
      ids:
        description: "Через запятую конкретные ID корпуса (перекрывает limit/group)"
        required: false
        default: ""

jobs:
  e2e:
    runs-on: ubuntu-latest
    timeout-minutes: 45
    concurrency:
      group: e2e-${{ github.ref }}
      cancel-in-progress: true

    steps:
      - uses: actions/checkout@v4

      - uses: actions/setup-python@v5
        with:
          python-version: "3.11"
          cache: pip

      - name: Install dependencies
        run: |
          pip install -r requirements.txt
          pip install telethon pytest-asyncio pyyaml

      - name: Restore Telegram session
        env:
          TELEGRAM_E2E_SESSION_B64: ${{ secrets.TELEGRAM_E2E_SESSION_B64 }}
        run: |
          mkdir -p bot_data
          echo "$TELEGRAM_E2E_SESSION_B64" | base64 -d > bot_data/telegram_e2e_session.session

      - name: Start bot (local mode)
        env:
          TELEGRAM_API_ID: ${{ secrets.TELEGRAM_API_ID }}
          TELEGRAM_API_HASH: ${{ secrets.TELEGRAM_API_HASH }}
          BOT_TOKEN: ${{ secrets.TEST_BOT_TOKEN }}
          LOCAL_MODE: "true"
        run: |
          python run_bot_local.py &
          echo $! > bot.pid
          sleep 15  # дать боту стартануть

      - name: Run E2E
        env:
          TELEGRAM_API_ID: ${{ secrets.TELEGRAM_API_ID }}
          TELEGRAM_API_HASH: ${{ secrets.TELEGRAM_API_HASH }}
          BOT_USERNAME: ${{ secrets.BOT_USERNAME }}
          CORPUS_LIMIT: ${{ github.event.inputs.limit }}
          CORPUS_GROUP: ${{ github.event.inputs.group }}
          CORPUS_IDS: ${{ github.event.inputs.ids }}
        run: |
          pytest tests/e2e/test_complex_addresses.py -m e2e -v -s --tb=short

      - name: Stop bot
        if: always()
        run: |
          if [ -f bot.pid ]; then
            kill $(cat bot.pid) || true
          fi

      - name: Upload artefacts
        if: always()
        uses: actions/upload-artifact@v4
        with:
          name: e2e-complex-addresses-${{ github.run_id }}
          path: |
            logs/
            data/address_verification*.jsonl
          retention-days: 14
```

**Важные моменты:**
- `workflow_dispatch` — запуск только по кнопке (`gh workflow run e2e-complex-addresses.yml -f limit=5`).
- `concurrency` — один запуск на ветку; повторный тык отменяет предыдущий.
- `timeout-minutes: 45` — корпус 24 адреса × ~1.5 мин на адрес = ~36 мин, + buffer.
- **Никакого cron** — согласовано.
- Секреты: переиспользуем существующие `TELEGRAM_E2E_SESSION_B64`, `TELEGRAM_API_ID`, `TELEGRAM_API_HASH`, `TEST_BOT_TOKEN` из уже настроенного `deploy.yml`. Если `BOT_USERNAME` ещё нет — добавляется отдельным step'ом в секреты (инструкция в PR).

### 4.4 Обновление документации

**Файл:** `docs/e2e_scenarios.md` — добавить:

```markdown
## SCENARIO-006 — Сложные адреса МО

**Цель:** валидировать, что бот корректно обрабатывает 24 адреса из корпуса
`tests/fixtures/mo_address_corpus.yaml` (деревни, г.о., СНТ/ДНП).

**Запуск локально:**
\`\`\`bash
# Требуется запущенный run_bot_local.py и сессия Telethon
./ci-venv/bin/python -m pytest tests/e2e/test_complex_addresses.py -m e2e -v
CORPUS_GROUP=mo_go_village ./ci-venv/bin/python -m pytest tests/e2e/test_complex_addresses.py -m e2e -v
\`\`\`

**Запуск через GitHub Actions:**
\`\`\`bash
gh workflow run e2e-complex-addresses.yml -f limit=5 -f group=mo_go_village
gh run watch
\`\`\`

**Критерий прохождения:** для каждого адреса — бот отвечает, найдено ≥ expected_min_offers,
все офферы в радиусе (×1.2) от эталонной CIAN map URL.
```

**Файл:** `README.md` (если есть) или `CLAUDE.md` — однострочное упоминание нового воркфлоу.

### 4.5 Расширение FlowTester

**Файл:** `tests/e2e/test_real_flow.py` — добавить метод в `FlowTester`:

```python
def collect_offers_from_final_response(self) -> list[dict]:
    """
    Парсит последнее сообщение бота в market flow — извлекает адреса офферов.
    Для помощи в E2E-верификации сложных адресов (SPEC-03).
    Возвращает: [{"address": str, "lat": float, "lon": float}, ...]
    """
    ...
```

Это мелкий хелпер, не меняющий существующие тесты. Парсит HTML-форматированный ответ бота, выцепляет ссылки/адреса, опционально запрашивает координаты через `geocoder.geocode_address_for_distance`.

## 5. Ключевые файлы

| Файл | Статус | Изменение |
|---|---|---|
| `tests/e2e/test_complex_addresses.py` | новый | Параметризованный E2E по корпусу |
| `tests/e2e/conftest.py` | модификация | + `assert_offers_match_cian_reference` |
| `tests/e2e/test_real_flow.py` | модификация (минимальная) | + `FlowTester.collect_offers_from_final_response` |
| `.github/workflows/e2e-complex-addresses.yml` | новый | Manual workflow |
| `docs/e2e_scenarios.md` | модификация | + SCENARIO-006 |
| `CLAUDE.md` | модификация | + команда запуска |

**Существующие функции, которые переиспользуем:**
- `FlowTester` из `test_real_flow.py` — полный flow `/market`.
- `scripts.lib.cian_reference.parse_reference_url` из SPEC-01.
- `parser.geo_utils.haversine` — расстояние.
- `core.geocoder.GeocoderService.geocode_address_for_distance` — координаты офферов.
- Существующие Telethon-фикстуры: `telegram_client`, `bot_entity`, `e2e_config` из `conftest.py`.
- `TELEGRAM_E2E_SESSION_B64` и прочие секреты из уже настроенного `deploy.yml`.

## 6. Критерии приёмки

1. Локально при запущенном `run_bot_local.py` команда `pytest tests/e2e/test_complex_addresses.py -m e2e -v` проходит минимум на подкорпусе из 5 адресов (смесь категорий).
2. `gh workflow run e2e-complex-addresses.yml -f limit=5` — зелёный прогон, артефакты доступны.
3. `docs/e2e_scenarios.md` обновлён, `CLAUDE.md` содержит команду запуска.
4. Существующие E2E (`test_real_flow.py`, `test_office_flow.py`, `test_radius_filtering.py`) — не модифицированы (кроме добавленного метода-хелпера), прогон зелёный.
5. Основной CI (`ci.yml`) по-прежнему игнорирует `tests/e2e/` — никакого регресса скорости сборки.

## 7. Риски и откат

| Риск | Митигация |
|---|---|
| Капча CIAN на длинном прогоне корпуса | Флаг `--limit` в workflow; возможность гонять по группам; кэш `OffersCache` |
| Telethon flood-limit при параллельных тестах | Последовательный прогон (`pytest -v` без `-n`); delay между адресами через фикстуру |
| Координаты оффера неизвестны — haversine фейлит | Helper `assert_offers_match_cian_reference` делает warn и не считает такой оффер для радиуса; не fail |
| Workflow тратит минуты Actions | Только manual trigger + `concurrency`-отмена; нет cron |
| Сессия Telethon истекла на проде | Существующая диагностика в `deploy.yml` (см. commit `9839ac3`) — переиспользуется |

**Откат:** revert merge-коммита удаляет:
- Новый тестовый модуль (не ломает другие тесты — новый файл).
- Workflow (никто не триггерит — ничего не ломается).
- Изменения в conftest/test_real_flow — они аддитивные (новая функция), можно удалить без следов.

## 8. Вопросы ревьюеру

1. **`radius_km * 1.2` — допуск разумный?** Или нужно жёстче (×1.0) / мягче (×1.5)?
2. **`expected_min_offers = 0` для borderline-кейсов** — это ок? Тест пройдёт, даже если бот ничего не нашёл. Или делать `xfail`?
3. **Координаты оффера** — дёргать geocoder в тесте (медленно, сеть) или ожидать, что FlowTester уже вытащит их из ответа бота? Сейчас предложен первый вариант.
4. **FlowTester.collect_offers_from_final_response** — норм расширить существующий класс или вынести в отдельный helper?

## 9. План PR после аппрува

- Ветка: `spec/03-e2e-complex-addresses` → `impl/03-e2e-complex-addresses`
- Один PR с полной реализацией.
- Перед merge — запускаем `gh workflow run e2e-complex-addresses.yml -f limit=3 -f ids=mo-simple-01,mo-go-village-01,mo-snt-01` и прикладываем артефакты к PR.
