# SPEC-02 — Унификация и расширение нормализации МО-адресов

- **Статус:** draft — на ревью
- **Автор:** @sidnevart (с помощью Claude)
- **Зависимости:** SPEC-01 (корпус + верификация) должен быть смержен до реализации SPEC-02
- **Есть прод-эффект:** да (за фича-флагом, default OFF)

## 1. Проблема

После исследования обнаружены четыре независимых проблемы в обработке адресов МО:

1. **Неполный regex-покрытие.** `core/geocoder.py:69-89` `_extract_small_locality` ловит только `д.`, `деревня`, `с.`, `село`, `пос.`, `посёлок`, `пгт`, `рп`. СНТ, ДНП, ДПК, хутор, территория, микрорайон (МКД) — пропускаются.
2. **Двойной парсинг.** Адрес разбирается дважды:
   - `core/geocoder.py:132-149` `normalize_mo_city_and_district` — при геокодинге.
   - `parser/cian_parser_v2.py:609-812` `extract_district_and_city` — при построении CIAN search URL. Использует собственные regex и алиасы (`балашихинский → балашиха`).
   Результаты рассинхронизированы: нормализованный geocoder'ом city/district не передаётся в CIAN-парсер, который снова парсит сырой адрес. Правки в одном месте не попадают в другое.
3. **Reverse-geocode не ловит locality.** `_resolve_district_by_coords` в Яндекс ищет только `kind=district` — деревня, посёлок, settlement обратно не возвращаются.
4. **Нет feature flag.** Любая правка сразу идёт в прод. На 5 пользователях это терпимо, но баг уровня "всё сломалось в Балашихе" аффектит всех.

Baseline (из SPEC-01) покажет, сколько из 24 кейсов зелёные сейчас — это target для улучшения.

## 2. Цель

1. Ввести фича-флаг `mo_address_normalization_v2` (default `False`).
2. За флагом: расширить regex-покрытие, ввести единый `ParsedAddress`, делегировать CIAN-парсер в geocoder, расширить reverse-geocode.
3. При `flag=False` — прод-поведение идентично текущему (бит-в-бит на существующих тестах).
4. Подтверждённое улучшение ≥ 70% проблемных кейсов в SPEC-01 baseline'е.

## 3. Не-цель

- Не трогаем бизнес-логику поиска аналогов (`bot/analog_search.py`, `parser/live_analog_search.py:_search_one_type` fallback-стратегии) — это другая слойка.
- Не добавляем новые источники геокодинга (Photon, Nominatim уже есть).
- Не меняем CIAN `create_search_url` (строки `parser/cian_parser_v2.py:1093-1249`) — оно получает нормализованный адрес уже наружу.

## 4. Решение

### 4.1 Feature flag

**Файл:** `core/feature_flags.py`

Добавляем новый флаг:

```python
# core/feature_flags.py
class FeatureFlags:
    ...
    @property
    def mo_address_normalization_v2(self) -> bool:
        return self._get_bool("mo_address_normalization_v2", default=False)
```

**Активация на проде:** через `config.yaml`:

```yaml
feature_flags:
  mo_address_normalization_v2: false   # включается вручную после smoke-теста
```

**Откат:** сет `false` → перезапуск сервиса. Ни один новый код при `false` не выполняется.

### 4.2 Расширение regex-покрытия

**Файл:** `core/geocoder.py`

**Изменения в `_SMALL_LOCALITY_PREFIXES`:**

```python
_SMALL_LOCALITY_PREFIXES = (
    # существующие
    "дер. ", "д. ", "деревня ",
    "с. ", "село ",
    "пос. ", "поселок ", "посёлок ",
    "пгт ", "рп ", "рабочий поселок ", "рабочий посёлок ",
    # новые
    "снт ", "с.н.т. ",
    "днп ", "д.н.п. ",
    "дпк ", "д.п.к. ",
    "хутор ", "х. ",
    "тер. ", "территория ",
    "мкр. ", "мкр ", "микрорайон ",
)
```

**Изменения в `_SMALL_LOCALITY_EXPANSIONS` и `_extract_small_locality`:**

Новые regex-паттерны добавляются в конец существующего кортежа (порядок важен — длинные формы первыми):

```python
patterns = (
    # существующие...
    # новые
    r"(снт\s+[а-яa-z0-9ё\-\"]+)",
    r"(с\.н\.т\.\s*[а-яa-z0-9ё\-\"]+)",
    r"(днп\s+[а-яa-z0-9ё\-\"]+)",
    r"(дпк\s+[а-яa-z0-9ё\-\"]+)",
    r"(хутор\s+[а-яa-z0-9ё\-]+)",
    r"(\bх\.\s*[а-яa-z0-9ё\-]+)",
    r"(тер\.\s*[а-яa-z0-9ё\-\"]+)",
    r"(территория\s+[а-яa-z0-9ё\-\"]+)",
    r"(микрорайон\s+[а-яa-z0-9ё\-]+)",
    r"(мкр\.?\s*[а-яa-z0-9ё\-]+)",
)
```

**Обратная совместимость:** функции `_extract_small_locality` и `_extract_mo_municipality` вызываются в любом случае — но их новые regex не влияют на прежние тесты, т.к. только дополняют, не меняют существующие. Флаг тут не требуется (это чистое расширение regex без побочных эффектов).

### 4.3 Единое DTO `ParsedAddress`

**Файл:** `core/models.py`

Новый dataclass рядом с существующими `Lot`, `Offer`:

```python
@dataclass
class ParsedAddress:
    """Структурированный разбор адреса после нормализации."""
    raw: str                     # исходная строка
    region: str = ""             # "москва" | "московская область"
    region_id: Optional[int] = None
    city: str = ""               # "москва" | "балашиха" | "одинцово" | ""
    district: str = ""           # "тверской" | "деревня пуршево" | ""
    locality: str = ""           # для МО: "деревня пуршево" (если есть), иначе ""
    street: str = ""             # "тверская" | ""
    house: str = ""              # "12" | ""
    coords: Optional[Tuple[float, float]] = None  # (lon, lat)
    is_moscow: bool = False
    is_mo: bool = False
```

**Почему отдельный `locality` рядом с `district`:**
- В Москве `district="тверской"` — это городской район.
- В МО `district="балашиха"` (либо г.о.), а `locality="деревня пуршево"` — это другой уровень иерархии.
- CIAN-парсеру нужно понимать, что ID района искать по `locality` если он есть, иначе по `district`.

### 4.4 Новая функция `parse_structured`

**Файл:** `core/geocoder.py` (добавить в `GeocoderService`).

```python
def parse_structured(self, address: str) -> ParsedAddress:
    """
    За флагом mo_address_normalization_v2: возвращает ParsedAddress.
    Без флага: не используется (вызовы проваливаются на старый путь).
    """
    if not FEATURE_FLAGS.mo_address_normalization_v2:
        raise RuntimeError("parse_structured called with flag off")
    ...
```

Реализация переиспользует существующие `_extract_mo_municipality`, `_extract_small_locality`, `_extract_street_name` — без дублирования логики.

### 4.5 Делегирование в CIAN-парсере

**Файл:** `parser/cian_parser_v2.py`

В `extract_district_and_city` (строки 609–812) — разветвление по флагу:

```python
def extract_district_and_city(self, address: str) -> Tuple[str, str]:
    from core.feature_flags import FEATURE_FLAGS
    if FEATURE_FLAGS.mo_address_normalization_v2:
        return self._extract_via_parsed_address(address)
    # --- старое поведение 1-в-1, ни строчки не трогаем ---
    return self._extract_district_and_city_legacy(address)

def _extract_via_parsed_address(self, address: str) -> Tuple[str, str]:
    from core.geocoder import GeocoderService
    parsed = GeocoderService().parse_structured(address)
    # Применяем CIAN-специфичные алиасы (балашихинский→балашиха и т.п.)
    city = self._apply_cian_city_aliases(parsed.city)
    district = parsed.locality or parsed.district
    return district, city
```

Алиасы `mo_cities` (строки 1133–1147 в `cian_parser_v2.py`) выносятся в отдельный метод `_apply_cian_city_aliases` — это минимальный рефактор, не меняющий поведения.

### 4.6 Расширение reverse-geocode

**Файл:** `core/geocoder.py`, функция `_resolve_district_by_coords`.

```python
async def _resolve_district_by_coords(self, lat: float, lon: float, is_mo: bool) -> str:
    kinds = ("district",)
    if FEATURE_FLAGS.mo_address_normalization_v2 and is_mo:
        kinds = ("district", "locality", "settlement", "hamlet")
    # ... остальная логика ...
```

При `flag=False` — абсолютно текущее поведение.

### 4.7 Тесты

**Новый файл** `tests/test_geocoder_mo_extended.py`:
- Параметризованный тест по YAML-корпусу из SPEC-01.
- **Dual-mode:** каждый кейс прогоняется дважды — с `flag=False` (проверка обратной совместимости) и `flag=True` (проверка улучшения).
- Используется `pytest.monkeypatch` для переключения флага.

```python
@pytest.mark.parametrize("entry", load_corpus(), ids=lambda e: e["id"])
@pytest.mark.parametrize("flag_on", [False, True], ids=["legacy", "v2"])
def test_mo_normalization(entry, flag_on, monkeypatch):
    monkeypatch.setattr(FEATURE_FLAGS, "_overrides", {"mo_address_normalization_v2": flag_on})
    result = GeocoderService().parse_address_components(entry["address"])
    if flag_on:
        assert result["city"] == entry["expected"]["city"]
        assert entry["expected"]["district"] in (result["district"], result.get("locality", ""))
    # При flag_on=False — только регрессия: результат совпадает с зафиксированным legacy-snapshot
```

**Legacy-snapshot:** отдельный файл `tests/fixtures/legacy_normalization_snapshot.json` — зафиксированный результат текущей main-логики для всех 24 кейсов. Генерируется один раз при старте спеки (`scripts/snapshot_legacy_normalization.py`). В тестах проверяем: при `flag=False` текущий код даёт тот же результат, что snapshot.

**Существующие тесты НЕ модифицируем:**
- `tests/test_geocoder_extended.py` продолжает тестировать legacy-путь с дефолтным `flag=False`.
- `tests/test_cian_parser_address_extraction.py` — то же.

### 4.8 Verification diff

В описании PR прикладываем **diff baseline-отчёта из SPEC-01**:

```
before: data/address_verification_before.jsonl (snapshot на ветке main)
after:  data/address_verification_after.jsonl  (snapshot на этой ветке, flag=True)
```

Скрипт `scripts/diff_verification_reports.py` считает:
- Сколько кейсов перешли из fail → match.
- Сколько регрессий (match → fail).
- Разбивка по `group`.

**Ожидаемый результат:** ≥ 70% кейсов из `mo_go_village` + `borderline` улучшились, 0 регрессий в `simple_moscow`.

## 5. Ключевые файлы

| Файл | Статус | Изменение |
|---|---|---|
| `core/feature_flags.py` | модификация | + флаг `mo_address_normalization_v2` |
| `core/geocoder.py` | модификация | + regex для СНТ/ДНП/хутор; + `parse_structured`; + ветка в reverse-geocode |
| `core/models.py` | модификация | + dataclass `ParsedAddress` |
| `parser/cian_parser_v2.py` | модификация | + ветка по флагу в `extract_district_and_city`; + `_apply_cian_city_aliases` |
| `config.yaml` | модификация | + секция `feature_flags` с флагом `false` |
| `tests/test_geocoder_mo_extended.py` | новый | Параметризованные тесты по корпусу |
| `tests/fixtures/legacy_normalization_snapshot.json` | новый | Snapshot текущего legacy-поведения |
| `scripts/snapshot_legacy_normalization.py` | новый | Генерация snapshot (одноразово) |
| `scripts/diff_verification_reports.py` | новый | Сравнение до/после (из SPEC-01) |

**Существующие функции, которые переиспользуем:**
- `_extract_mo_municipality`, `_extract_small_locality`, `_extract_street_name` — существующие regex-хелперы.
- `mo_cities` dict (алиасы городов МО) — выносится в метод без изменения содержимого.
- `FEATURE_FLAGS._get_bool` — механика чтения флагов.

## 6. Критерии приёмки

1. `./ci-venv/bin/python -m pytest tests/ --ignore=tests/e2e -v` — зелёные, в том числе с flag=False (legacy-snapshot).
2. `./ci-venv/bin/python -m pytest tests/test_geocoder_mo_extended.py -v` — все 24×2 кейса зелёные при ожидаемых группах.
3. `./ci-venv/bin/python scripts/verify_address_corpus.py --output data/address_verification_after.jsonl` с включённым флагом — отчёт улучшен по сравнению с baseline.
4. `./ci-venv/bin/python scripts/diff_verification_reports.py before.jsonl after.jsonl` — ≥ 70% улучшения, 0 регрессий на `simple_moscow`.
5. Ручная проверка: запустить бота локально с `mo_address_normalization_v2: false` и прогнать 3 адреса — поведение идентично main. Включить флаг, прогнать те же 3 — улучшение видно в чате.

## 7. Риски и откат

| Риск | Митигация |
|---|---|
| Расширенный regex ловит ложные срабатывания (напр. улица "Микрорайонная" → прочитана как микрорайон) | Regex требует пробел после ключевого слова + границу слова; unit-тесты покрывают ложные кейсы из `simple_moscow` |
| `parse_structured` падает на странных адресах (None, пустая строка, только цифры) | Defensive: возвращает `ParsedAddress(raw=address)` без полей |
| `FEATURE_FLAGS._overrides` не поддерживает runtime-переключение в тестах | Используем `pytest.monkeypatch` на `FeatureFlags._get_bool` напрямую |
| Snapshot `legacy_normalization_snapshot.json` становится out-of-sync c main | CI-гейт: пересчитать snapshot и убедиться, что он совпадает с файлом — fail если отличается |
| Включение флага в проде ломает конкретного пользователя | Флаг выключается мгновенно через `config.yaml` + перезапуск (< 1 минута) |

**Откат кода:** revert merge-коммита. Из-за флага default=false, до revert'а поведение на проде НЕ МЕНЯЕТСЯ — включение флага требует отдельного ручного действия.

## 8. Вопросы ревьюеру

1. **Название флага** `mo_address_normalization_v2` устраивает, или хочется короче (`mo_norm_v2`, `geo_v2`)?
2. **`ParsedAddress` в `core/models.py`** или в `core/geocoder.py` рядом с `GeocodingResult`? Сейчас предложено в `core/models.py` как доменная модель.
3. **Legacy-snapshot — хранить в git?** Плюс: детектирует регрессии. Минус: каждое изменение legacy-пути потребует обновления snapshot.
4. **Порядок включения на проде:** сразу включить после merge или вручную по сегментам?

## 9. План PR после аппрува

- Ветка: `spec/02-mo-address-normalization` → `impl/02-mo-address-normalization`
- Один PR с полной реализацией.
- В описании: diff-отчёт, scaled-down скриншоты из бота (до/после для 2 адресов).
