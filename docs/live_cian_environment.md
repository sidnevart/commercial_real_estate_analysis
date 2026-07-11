# Live CIAN Environment — runbook

> Поднятие и эксплуатация live-поиска аналогов на CIAN (прямой маршрут, без прокси).
> Документирует всё, что сделано, чтобы live-CIAN заработал, включая headless-режим.

Дата: 2026-07-11. Спецификация восстановления: `docs/superpowers/specs/2026-07-10-live-cian-recovery-design.md`.

## TL;DR

Live-CIAN работает на прямом маршруте (`USE_PROXIES=false`) и в **headless-режиме**.
Капчи нет. «0 аналогов» и «cian_blocked» были тремя отдельными багами (все починены):

1. **Ложный маркер капчи** `cian-captcha` матшил код интерсептора, который CIAN встраивает
   в каждую нормальную страницу → поиск ложно падал в «блок».
2. **Маскирование ошибок**: `PermissionError` от `psutil` вылетал как неклассифицированное
   исключение → historical-fallback не срабатывал → вводящая в заблуждение запись «0 аналогов».
3. **Headless-блок WAF**: в headless UA содержит `HeadlessChrome` → CIAN WAF блокирует по
   этому маркеру. Чинится override User-Agent.

## Как запускать

### Локально (macOS) — headless, чтобы не отбирать дисплей

```bash
CIAN_HEADLESS=true ./ci-venv/bin/python scripts/run_address_regression.py \
  --addresses "Москва, Тверская улица, 12с17" \
  --clean-cache --require-live --timeout 420 --no-reports
```

`CIAN_HEADLESS=true` включает headless=`new` + нормальный UA + CDP-стелс (см. ниже).
Без флага на macOS открывается видимое окно Chrome (не мешает CIAN, но мешает работать).

### На сервере (Linux, без дисплея)

На Linux без `DISPLAY` headless включается автоматически (`should_use_headless()` → True).
Достаточно `USE_PROXIES=false` (прямой маршрут) — CIAN грузится через headless + UA override.

### Быстрая проверка Chrome↔CIAN (bounded probe, ~20с)

```bash
CIAN_HEADLESS=true ./ci-venv/bin/python scripts/check_chrome_ready.py --timeout 180
# exit: 0=ready  2=cian_blocked  3=timeout  4=startup_error
```

Ожидается `ready` (Chrome стартует, CIAN грузится). Если `cian_blocked` — см. «Что может пойти не так».

## Что было починено (коммиты)

| Коммит | Проблема | Решение |
|--------|----------|---------|
| `be2e1d0` | `PermissionError` от `psutil` (macOS sandbox) вылетает из создания Chrome как нетипизированное исключение → `live_failure=None` → historical-fallback молчит → «0 аналогов» | `_cleanup_zombie_chrome` стал best-effort (ловит `PermissionError`/`OSError`); `get_driver` классифицирует предстартовые ошибки как `ChromeStartupError` → fallback срабатывает корректно |
| `dda04b0` | Bounded Chrome-probe рапортовал ложный `startup_error` (worker-сабпроцесс не имел корня проекта в `sys.path` → `ModuleNotFoundError: parser`) | `check_chrome_ready.py` добавляет корень проекта в `sys.path` на уровне модуля (работает и wrapper, и worker) |
| `96cdb1a` | **Ложный маркер капчи** `cian-captcha` совпадал с кодом `window.cianCaptchaInterceptor` на каждой странице CIAN → ложный `CianAccessBlockedError` | Голый `cian-captcha` убран из `_CIAN_BLOCK_MARKERS` и `has_captcha.access_block_markers`. Реальные челленджи ловятся по сильным маркерам: `smartcaptcha.yandexcloud.net`, `<title>captcha`, `cian_waf_block`, «вы не робот», «доступ ограничен/заблокирован», `access denied/blocked` |
| `9e38e49` | **Headless-блок WAF**: `HeadlessChrome` в UA → CIAN WAF (`cian_waf_block`) | `_normal_chrome_ua()` строит нормальный UA под detected-версию Chrome; в headless ставится `--user-agent` + CDP-стелс (`navigator.webdriver=undefined`, languages, `window.chrome`) и `Network.setUserAgentOverride` на каждый документ |

## Ключевая находка: headless и CIAN WAF

CIAN использует WAF (Qrator-стиль). Блок-страница: `title="Ошибка - Циан"`,
`Код страницы: cian_waf_block`, виден exit-IP. WAF детектит headless **только** по
подстроке `HeadlessChrome` в User-Agent:

- Windowed: UA нормальный → CIAN грузится (2.2 МБ, реальный контент).
- Headless `new` без правки: UA содержит `HeadlessChrome` → `cian_waf_block`.
- Headless + нормальный UA (+ `navigator.webdriver=undefined`): CIAN грузится полностью.

`undetected-chromedriver` 3.5.5 в headless **не** убирает `HeadlessChrome` сам — поэтому
override UA обязателен (`parser/chrome_singleton.py: _normal_chrome_ua` + CDP в `_create_driver`).

UA собирается из detected major-версии Chrome: macOS-UA локально, Windows-UA на Linux-сервере
(Windows — самый частый десктоп, наименее подозрительный).

## Подтверждение (валидация)

- **Windowed гейт**: Тверская 12с17 → 77 live-аналогов (38 sale + 39 rent); Миклухо-Маклая 18/2 → 17 live-аналогов. Оба `--require-live` ✅, оба ранее давали 0.
- **Headless probe** (`CIAN_HEADLESS=true`): `ready`, Chrome 149, CIAN грузится (скриншот `/tmp/cian_headless_ua.png` — нормальная домашняя страница, без капчи).
- **Тесты**: полный non-E2E suite — 1025 passed, 4 skipped.
- **Визуально**: HTML домашней страницы (2.2 МБ, title «Циан — база недвижимости…») содержит интерсептор `cianCaptchaInterceptor({enabled:true, iframeUrl:"https://www.cian.ru/cian-captcha-iframe/"})`, но **это код интерсептора на каждой странице, а не капча**. Сама капча через iframe появляется только при флагнутом API-вызове.

## Переменные окружения

| Переменная | По умолчанию | Назначение |
|------------|--------------|------------|
| `USE_PROXIES` | `false` | Прямой маршрут (`false`) vs прокси. Production recovery идёт прямым маршрутом. |
| `CIAN_HEADLESS` | `false` (macOS) / авто на Linux | `true` → headless=`new` + UA override + стелс. **Рекомендуется для сервера и локального тестирования.** |
| `CHROME_VERSION_MAIN` | авто-detect | Явно задать major-версию Chrome (если авто-detect не сработал). |
| `CIAN_CHROME_PROFILE_DIR` | temp | Персистентный профиль (сессия). |
| `analog_search_live_only` (config.yaml) | `true` | Tier-1 CSV пропускается, сразу live-CIAN. |

## Архитектура поиска (кратко)

`bot/analog_search.find_analogs_for_address` → Tier-1 (CSV/historical, пропускается при `live_only=true`)
→ Tier-2 live (`parser/live_analog_search.search_analogs_live` через `ChromeSingleton`). Ошибки
`CianAccessBlockedError` / `ChromeStartupError` / `LiveSearchTimeoutError` классифицируются в
`_search_live_or_classify` (`bot/analog_search.py:765`) → `live_failure` → historical-fallback с
маркировкой снимка (`bc13786`). Фильтры: дедуп → район → площадь → радиус → проверка активности.

## Что может пойти не так

- **probe = `cian_blocked` (`cian_waf_block`)**: headless без UA-override, либо IP попал в
  чёрный список WAF. Проверить UA (не должно быть `HeadlessChrome`), при IP-блоке — это
  IP-reputation, нужен другой exit-IP (прокси — отдельное решение).
- **probe = `startup_error`**: Chrome не стартует. Проверить версию Chrome/драйвера, диск,
  `CHROME_VERSION_MAIN`. `PermissionError` теперь классифицируется, а не маскируется.
- **«0 аналогов» без блока**: live отработал, но фильтры всё срезали. Включить trace
  («Search Trace UI»), проверить геокод/радиус/площадь. Это НЕ капча.
- **Chrome падает под нагрузкой**: при тяжёлом многовкладочном rent-парсинге (до 13 батчей)
  Chrome-процесс может умереть (`session deleted` / `Connection refused` / «browser closed
  connection»). Это **отдельная** проблема стабильности `tab_based_parser` — **не связана с
  доступом к CIAN и не связана с headless-детектом**. Эмпирика:
  - Windowed: Тверская доходит до конца (77 аналогов); при накопленной нагрузке rent-фаза
    крашится, но рестарт-луп восстанавливается (Миклухо → 17 аналогов).
  - Headless: доступ к CIAN и sale-парсинг стабильны; полный rent multi-tab гейт падал, **когда
    у дев-машины было <100 МБ free memory** (после 6+ прогонов в сессии). На чистой основе
    (0 осиротевших процессов) гейт заходит заметно дальше, но при системном дефиците RAM Chrome
- Chrome lifecycle теперь ограничен одним runtime owner и parser-scoped work tab.
  При timeout завершается только известное поколение нашего Chrome; глобальные pkill/killall
  запрещены. Resource pressure классифицируется отдельно и останавливает bounded smoke.

## Production-верификация 3 флоу

Production принадлежит только Compose project `sidnevart-cre-prod` в namespace с sentinel.
Существующие серверные каталоги и Compose projects не просматривать и не изменять.

До deploy локально выполнить:

```bash
python scripts/run_address_regression.py --clean-cache --require-live --no-reports \
  --addresses "Москва, Тверская улица, 12с17||Москва, Миклухо-Маклая, 18/2||Россия, Московская область, городской округ Балашиха, деревня Пуршево||Москва, Холодильный переулок, 3||Люберцы, улица Барыкина, 3"
python -m parser.scheduler_v2 --test
```

После digest deploy запускать проверки только внутри нашего gateway/namespace:

- реальный `/evaluate` до финального ответа;
- реальный `/market` до финального ответа;
- bounded утренний parser smoke: один Torgi page, один lot, одна CIAN page, без
  persistence и notifications;
- наблюдение логов только контейнера `sidnevart-cre-prod` до 15 минут, пока есть
  batch/page/offer progress.

Torgi может требовать RU route; `TORGI_ROUTE=auto` сначала пробует direct, затем не более
трёх target-specific proxies. Telegram proxy не переиспользуется для CIAN/Torgi.

## Out of scope

- Покупка прокси-пула / residential-IP (CIAN на прямом IP работает).
- Автоматический CAPTCHA-solver: реальной капчи на прямом маршруте нет. Если когда-либо
  появится реальный SmartCaptcha (`smartcaptcha.yandexcloud.net`), маркер остался в детекции —
  тогда отдельное решение.
- Перепроектирование Torgi-парсинга, финансовых формул.
