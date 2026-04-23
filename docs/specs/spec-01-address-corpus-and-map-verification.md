# SPEC-01 — Корпус сложных МО-адресов и утилита CIAN map-верификации

- **Статус:** draft — на ревью
- **Автор:** @sidnevart (с помощью Claude)
- **Связанные спеки:** блокирует SPEC-02, SPEC-03
- **Без прод-эффекта:** да (инструменты + датасет, прод-логика не меняется)

## 1. Проблема

Бот нестабильно работает на сложных адресах Московской области: деревни, сёла, посёлки, городские округа (г.о.), СНТ/ДНП. В коде уже есть попытки решения (`core/geocoder.py:23-149`, `parser/cian_parser_v2.py:609-812`, fallback-стратегии в `parser/live_analog_search.py:470-533`), но:

1. **Нет воспроизводимого датасета** проблемных адресов — баги описываются "на пальцах".
2. **Нет инструмента сверки** результата бота с эталонной картой CIAN. Пользователь присылает URL вроде `https://www.cian.ru/map/?center=55.65,37.50&zoom=15&region=1&...` и руками смотрит, что "вот там же есть офферы" — но это не проверяется в тестах.
3. **Нельзя измерить регрессии/улучшения.** Без baseline'а любая правка нормализации в SPEC-02 недоказуема.

## 2. Цель

Создать:
1. **Корпус** из 20–30 тестовых адресов МО с эталонными ожиданиями.
2. **Утилиту `parse_reference_url`** — парсит эталонные CIAN URL двух форм (`/map/?center=...` и `/cat.php?bbox=...`) в унифицированный `VerificationTarget`.
3. **Скрипт `scripts/verify_address_corpus.py`** — прогоняет корпус через реальную нормализацию и live-поиск бота, сверяет результат с эталоном, пишет JSON-отчёт.
4. **Юнит-тесты** на схему корпуса и на оба формата эталонных URL.

Никаких правок prod-логики — эта спека строго про инструменты и датасет. Результат: на main появляется baseline-отчёт, который SPEC-02 будет улучшать.

## 3. Не-цель

- Не улучшаем нормализацию адресов — это SPEC-02.
- Не добавляем E2E-тесты через Telethon — это SPEC-03.
- Не парсим реальную страницу CIAN map в браузере (пользователь подтвердил: offline-сравнение достаточно).

## 4. Решение

### 4.1 YAML-схема корпуса

**Файл:** `tests/fixtures/mo_address_corpus.yaml`

```yaml
version: 1
entries:
  - id: mo-simple-01
    group: simple_moscow                     # simple_moscow | mo_go_village | borderline
    address: "Москва, Тверская улица, 12"
    segment: office                          # office | retail | warehouse | industrial | land
    area_range: [40, 150]                    # [min_area, max_area] для CIAN minarea/maxarea
    deal_type: rent                          # rent | sale
    expected:
      city: "москва"
      district: ""                           # пусто если сверка по улице
      region_id: 1
    reference_urls:
      - kind: map
        url: "https://www.cian.ru/map/?deal_type=rent&engine_version=2&maxarea=150&minarea=40&offer_type=offices&office_type%5B0%5D=1&region=1&zoom=15&center=55.76,37.60"
        primary: true
    expected_min_offers: 5
    notes: "Базовый кейс — центр Москвы, офис, аренда"

  - id: mo-go-village-01
    group: mo_go_village
    address: "Московская область, городской округ Балашиха, деревня Пуршево"
    segment: office
    area_range: [40, 200]
    deal_type: rent
    expected:
      city: "балашиха"
      district: "деревня пуршево"
      region_id: 1752                         # балашиха
    reference_urls:
      - kind: map
        url: "https://www.cian.ru/map/?deal_type=rent&engine_version=2&maxarea=200&minarea=40&offer_type=offices&office_type%5B0%5D=1&region=4593&zoom=14&center=55.78,37.94"
        primary: true
      - kind: list                            # cat.php?bbox=... — вспомогательный, иногда ошибочный
        url: "https://www.cian.ru/cat.php?deal_type=rent&engine_version=2&maxarea=200&minarea=40&offer_type=offices&office_type%5B0%5D=1&bbox=55.76,37.90,55.80,37.98"
        primary: false
    expected_min_offers: 1
    notes: "Классический г.о. + деревня; сейчас ломается в normalize_mo_city_and_district"

  - id: mo-snt-01
    group: borderline
    address: "Московская область, Ленинский район, СНТ Заря"
    segment: land
    area_range: [500, 5000]
    deal_type: sale
    expected:
      city: ""                                # не удаётся определить — fallback на область
      district: "снт заря"
      region_id: 4593
    reference_urls:
      - kind: map
        url: "https://www.cian.ru/map/?deal_type=sale&engine_version=2&maxarea=5000&minarea=500&offer_type=suburban&region=4593&zoom=13&center=55.58,37.52"
        primary: true
    expected_min_offers: 0                    # разрешено быть 0 — рынок редкий
    notes: "СНТ — сейчас regex не ловит, ожидаемый fail для SPEC-02"
```

**Категории (`group`):**

| group | Кол-во адресов | Примеры |
|---|---|---|
| `simple_moscow` | 6 | Москва с улицей — базовый smoke |
| `mo_go_village` | 10 | г.о. Балашиха/Одинцово/Домодедово + деревня/посёлок |
| `borderline` | 8 | СНТ/ДНП, адреса без явного г.о., хутор, посёлок в неизвестном районе |

**Итого: 24 адреса** (в пределах оговорённых 20–30).

**Валидация схемы** — юнит-тест `tests/test_address_corpus_schema.py`:
- YAML парсится;
- каждая запись содержит обязательные поля;
- `group` ∈ {simple_moscow, mo_go_village, borderline};
- у каждой записи минимум 1 `reference_url` с `primary: true`;
- `area_range` — пара возрастающих положительных чисел;
- `deal_type` ∈ {rent, sale};
- ID'ы уникальны.

### 4.2 Парсер эталонных URL

**Файл:** `scripts/lib/cian_reference.py` (новый модуль; не импортируется из прод-кода, чтобы не плодить зависимостей).

**Публичный API:**

```python
from dataclasses import dataclass
from typing import Optional, Literal

@dataclass
class VerificationTarget:
    kind: Literal["map", "list"]
    center_lat: float
    center_lon: float
    radius_km: float              # из zoom для map; из полудиагонали bbox для list
    region: Optional[int]
    deal_type: str
    offer_type: str               # "offices" | "suburban" | ...
    office_type: Optional[str]    # "1" | "2" | ... (если есть)
    minarea: Optional[int]
    maxarea: Optional[int]
    street_id: Optional[int]      # только для list

def parse_reference_url(url: str) -> VerificationTarget: ...
```

**Логика:**

1. Парсим URL через `urllib.parse.urlparse` + `parse_qsl` (никакого string slicing).
2. Если `path == "/map/"`:
   - `center` ожидаемо в формате `"lat,lon"`.
   - `zoom` → радиус через таблицу (zoom=15 ≈ 0.7 км по горизонтали в Москве, zoom=14 ≈ 1.5, zoom=13 ≈ 3.0). Таблица в том же модуле, константа `_ZOOM_TO_RADIUS_KM`.
3. Если `path == "/cat.php"` и есть `bbox`:
   - `bbox = "lat1,lon1,lat2,lon2"`.
   - Центр = середина bbox. Радиус = половина диагонали через haversine.
4. Остальные params читаются как есть: `region`, `deal_type`, `offer_type`, `office_type[0]`, `minarea`, `maxarea`, `street[0]`.
5. Если URL не соответствует ни одному шаблону → `ValueError`.

**Юнит-тесты** `tests/test_cian_reference_parser.py`:
- Примеры из переписки парсятся без ошибок.
- `/map/?center=55.65130290110646,37.50726332422343&zoom=15&region=1&...` → `kind=map, center_lat=55.651..., radius_km≈0.7, region=1`.
- `/cat.php?bbox=55.65349430480998,37.48472794890396,55.67641763349931,37.54961594939225&street[0]=925&...` → `kind=list, center_lat=55.664..., center_lon=37.517..., radius_km≈1.7, street_id=925`.
- Ошибки: URL без `center` в map-форме → `ValueError`; URL без `bbox` в list-форме → `ValueError`.

### 4.3 Скрипт верификации

**Файл:** `scripts/verify_address_corpus.py`

**Интерфейс:**

```bash
./ci-venv/bin/python scripts/verify_address_corpus.py \
  --corpus tests/fixtures/mo_address_corpus.yaml \
  --limit 5 \
  --group mo_go_village \
  --output data/address_verification.jsonl \
  --dry-run            # не делает live-поиск, только нормализацию + сверку URL-params
```

**Последовательность для каждой записи:**

1. Читаем запись из YAML.
2. Вызываем `core.geocoder.GeocoderService().geocode_address(address)` → получаем `GeocodingResult` с нормализованными `city`, `district`, координатами.
3. Сверяем `city`/`district` с `expected.*`. Расхождения → `diffs.normalization`.
4. Если `--dry-run`: **не вызываем** `search_analogs_live`, переходим к сверке URL.
5. Иначе вызываем `parser.live_analog_search.search_analogs_live(address=..., area=area_range[0]*1.2, segment_key=segment, deal_type=deal_type, coords=(lon, lat))`. Получаем `List[Offer]`.
6. Для каждой `reference_urls`:
   - `target = parse_reference_url(ref.url)`.
   - Сравниваем `target.region / deal_type / offer_type / office_type / minarea / maxarea` с тем, что бот положил в `offer.search_map_url` (первый оффер или агрегированно).
   - Считаем сколько офферов попадают в радиус `target.radius_km` от `(target.center_lat, target.center_lon)` через haversine.
   - Если `primary=true` и все офферы в радиусе и количество ≥ `expected_min_offers` → `match=true`. Иначе — `diffs.offers`.
7. Результат пишем одной строкой в `data/address_verification.jsonl`:

```json
{
  "id": "mo-go-village-01",
  "address": "...",
  "group": "mo_go_village",
  "normalization": {"city_expected": "балашиха", "city_actual": "балашиха", "district_expected": "деревня пуршево", "district_actual": "", "match": false},
  "live_search": {"offers_found": 3, "offers_in_radius": 1, "expected_min": 1, "match": true},
  "url_params": {"map": {"region_match": true, "minarea_match": true, ...}},
  "overall_match": false,
  "diffs": ["district_missing", "2_offers_outside_primary_radius"]
}
```

**Поведение при ошибках:**
- Любой exception при геокодинге/live-поиске ловим, пишем `"error": "..."`, `"overall_match": false`. Не падаем — продолжаем по остальным записям.
- Chrome для live-поиска используется через существующий `ChromeSingleton` (один на весь прогон).
- Кэш `OffersCache` не инвалидируется.

**Аргументы CLI:**
- `--corpus PATH` — путь к YAML (default: `tests/fixtures/mo_address_corpus.yaml`).
- `--limit N` — прогнать только первые N записей после фильтра (для отладки).
- `--group NAME` — фильтр по категории.
- `--id ID` — прогнать одну конкретную запись.
- `--output PATH` — JSONL файл (default: `data/address_verification.jsonl`).
- `--dry-run` — без live-поиска.
- `--verbose` — подробный лог в stderr.

### 4.4 Юнит-тесты

| Файл | Что проверяем |
|---|---|
| `tests/test_address_corpus_schema.py` | Схема YAML валидна; все 24 записи парсятся; ID уникальны |
| `tests/test_cian_reference_parser.py` | `parse_reference_url` на обеих формах; граничные случаи; невалидные URL |

## 5. Ключевые файлы и их роли

| Файл | Статус | Роль |
|---|---|---|
| `tests/fixtures/mo_address_corpus.yaml` | новый | Датасет |
| `scripts/lib/__init__.py` | новый | Пакет для вспомогательных скриптов |
| `scripts/lib/cian_reference.py` | новый | `parse_reference_url`, `VerificationTarget` |
| `scripts/verify_address_corpus.py` | новый | CLI-прогон корпуса |
| `tests/test_address_corpus_schema.py` | новый | Тест схемы |
| `tests/test_cian_reference_parser.py` | новый | Тест парсера URL |
| `data/address_verification.jsonl` | **не коммитится** (добавить в `.gitignore`) | Baseline-отчёт, генерируется локально |
| `data/.gitkeep` | уже есть | — |

**Существующие функции, которые переиспользуем (БЕЗ изменений):**
- `core.geocoder.GeocoderService.geocode_address` (основной pipeline геокодинга)
- `parser.live_analog_search.search_analogs_live` (live-поиск через ChromeSingleton)
- `parser.geo_utils.haversine` (для расчёта расстояния)
- `parser.chrome_singleton.get_chrome` (один Chrome на прогон)

## 6. Критерии приёмки

1. `./ci-venv/bin/python -m pytest tests/test_address_corpus_schema.py tests/test_cian_reference_parser.py -v` — зелёные.
2. `./ci-venv/bin/python scripts/verify_address_corpus.py --dry-run --limit 5` — завершается без ошибок, пишет отчёт.
3. `./ci-venv/bin/python scripts/verify_address_corpus.py --limit 3 --group simple_moscow` — пишет отчёт (может показывать расхождения).
4. Парсер обрабатывает оба URL, присланных пользователем:
   - `https://www.cian.ru/map/?deal_type=rent&...&center=55.65130290110646,37.50726332422343`
   - `https://www.cian.ru/cat.php?deal_type=rent&...&bbox=55.65349430480998,37.48472794890396,55.67641763349931,37.54961594939225&street[0]=925`
5. Существующие unit-тесты `./ci-venv/bin/python -m pytest tests/ --ignore=tests/e2e -v` — зелёные 1-в-1 с main (ничего не сломано).
6. В `CLAUDE.md` или `docs/e2e_scenarios.md` коротко упомянут новый инструмент.

## 7. Риски и откат

| Риск | Митигация |
|---|---|
| `search_analogs_live` падает на сложных адресах и ломает прогон | `try/except` на каждой записи; отчёт содержит `error`, прогон продолжается |
| Chrome не стартует в dev-окружении | `--dry-run` флаг позволяет прогнать нормализацию без Chrome |
| Корпус становится источником правды, но содержит ошибки в эталонах | В PR эталоны валидируются парно: автор руками открывает URL и сверяет — чек-лист в PR template |
| `data/address_verification.jsonl` попадёт в репо | Добавлен в `.gitignore` |

**Откат:** PR содержит только новые файлы. Revert merge-коммита удаляет всё без побочных эффектов.

## 8. Вопросы ревьюеру

1. **Согласованы ли эталонные URL?** В спеке несколько примерных URL — я соберу финальные 24 в ходе реализации, руками проверяя каждый. Ок?
2. **Зум → радиус таблица.** Сейчас предлагаю эмпирическую таблицу `{13: 3.0, 14: 1.5, 15: 0.7, 16: 0.35}`. Достаточно для верификации или нужна точная формула `radius = 156543 * cos(lat) / 2^zoom / 1000` (Mercator)?
3. **Нужен ли сам `data/address_verification.jsonl` в PR** как snapshot baseline, или хранить только в Action artefacts / локально?

## 9. План PR после аппрува

- Ветка: `spec/01-address-corpus-map-verification` → `impl/01-address-corpus-map-verification`
- Один PR с полной реализацией.
- В описании PR: команды для локальной проверки + скриншот отчёта по 3 кейсам.
