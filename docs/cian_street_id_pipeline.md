# CIAN Street ID Pipeline (Москва/МО)

## Что реализовано

1. `parser/cian_street_registry.py`
- Локальный реестр `street_id` в SQLite: `data/cian_streets.db`
- Быстрый lookup: exact + fuzzy
- Bootstrap из legacy JSON (`parser/data/cian_street_ids_simple.json`, `parser/data/cian_streets_database.json`)
- Экспорт обратно в JSON для совместимости

2. Обновлён `parser/cian_parser_v2.py`
- `find_street_id()` теперь работает по цепочке:
  1. локальный registry
  2. внешний resolver-service (`CIAN_STREET_RESOLVER_URL`)
  3. прямой CIAN lookup (HTTP/Selenium), если включён
- Успешные `street_id` автоматически сохраняются в локальный registry

3. Новый сервис-резолвер
- `scripts/cian_street_resolver_service.py`
- HTTP endpoint: `POST /resolve` (`street`, `city`) -> `street_id`
- Можно поднять на отдельной ноде с residential/mobile proxy

4. Batch-пополнение справочника
- `scripts/build_cian_street_registry.py`
- Массово обрабатывает TXT со street/address и заполняет `data/cian_streets.db`

## Переменные окружения

- `CIAN_STREET_RESOLVER_URL` - URL внешнего resolver-service
- `CIAN_STREET_RESOLVER_TOKEN` - Bearer token для resolver-service
- `CIAN_STREET_RESOLVER_TIMEOUT_SEC` - timeout для resolver-service (по умолчанию 12)
- `CIAN_ENABLE_DIRECT_STREET_LOOKUP` - `true/false` (fallback к прямому CIAN API)
- `CIAN_STREET_HTTP_PROXY` - proxy URL для прямого HTTP lookup к CIAN
- `CIAN_STREET_HTTP_TIMEOUT_SEC` - timeout прямого HTTP lookup (по умолчанию 12)
- `CIAN_STREET_HTTP_UA` - user-agent для прямого HTTP lookup

## Как запускать

### 1) Поднять resolver-service (на отдельной ноде)

```bash
python scripts/cian_street_resolver_service.py --host 0.0.0.0 --port 8093 --token YOUR_TOKEN
```

Если нужен Selenium fallback:

```bash
python scripts/cian_street_resolver_service.py --host 0.0.0.0 --port 8093 --token YOUR_TOKEN --selenium
```

### 2) Подключить основной парсер к resolver-service

```bash
export CIAN_STREET_RESOLVER_URL="http://RESOLVER_HOST:8093"
export CIAN_STREET_RESOLVER_TOKEN="YOUR_TOKEN"
export CIAN_ENABLE_DIRECT_STREET_LOOKUP="false"
```

### 3) Массово заполнить street ID из списка улиц/адресов

Для списка улиц:

```bash
python scripts/build_cian_street_registry.py \
  --input streets_moscow_mo.txt \
  --city "москва" \
  --export-json \
  --misses unresolved.txt
```

Для списка полных адресов:

```bash
python scripts/build_cian_street_registry.py \
  --input addresses.txt \
  --addresses \
  --export-json \
  --misses unresolved.txt
```

## Практический сценарий для обхода captcha

1. Основной сервер не ходит напрямую в `geocoded-for-search`.
2. Основной сервер дергает внешний resolver-service.
3. Resolver-service расположен на ноде с residential/mobile IP или со стабильной браузерной сессией.
4. Найденные `street_id` кэшируются в SQLite/JSON и переиспользуются без сетевых запросов.

Так достигается:
- стабильное получение `street[0]` с сервера без постоянных captcha-провалов;
- массовый сбор в локальный справочник;
- интеграция в текущий `create_search_url` пайплайн.
