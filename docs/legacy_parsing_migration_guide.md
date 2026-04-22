# Legacy CIAN Parsing: How Old Repo Worked and What to Mirror Here

## 1) Goal of this doc

This is a technical map of how parsing worked in the old project (`commercial_real_estate_analysis_olddd`) and what must be preserved in the current project so address coverage stays high (Moscow + MO, including complex strings with districts/microdistricts/streets).

Key source files studied in old repo:

- `parser/cian_parser_v2.py`
- `parser/main_v2.py`
- `parser/threaded_parser.py`
- `parser/tab_based_parser.py`
- `parser/driver_pool.py`
- `parser/offers_cache.py`
- `parser/address_parser.py`
- `parser/lot_district.py`
- `run_parser.py`

## 2) Old repo: end-to-end parsing flow

### 2.1 Entry point and orchestration

Orchestrator: `parser/main_v2.py`

Pipeline for each lot:

1. Load lots (`fetch_lots`).
2. Deduplicate (`dedup_db`) in production mode.
3. For each lot:
4. Recalculate district in cache (`offers_cache.recalculate_districts_in_cache`).
5. Call `process_lot_with_smart_pagination(...)`.
6. Inside it, call `CianParserV2.parse_offers_from_address(...)`.
7. Get sale/rent offers, compute distances (Yandex geocode + Vincenty), filter by radius.
8. Persist offers to Sheets/CSV, compute lot metrics, save checkpoint.

Important: old project was tolerant to partial failures. If one branch failed (district ID, one page, one batch), fallback branches still continued.

### 2.2 Address parsing and location extraction in old `CianParserV2`

Core methods:

- `extract_district_and_city(address)`
- `extract_street_name(address)`
- `find_district_id_static(district)`
- `find_street_id(street_name, city)`
- `create_search_url(...)`

How city/district extraction worked (old logic):

- Detected Moscow via `москва`/`зеленоград`.
- Detected MO via multiple markers (`московская область`, `обл московская`, `м.о.`, `мо,`).
- For MO, tried city extraction from patterns:
  - `город ...`
  - `г. ...`
  - `городской округ ...`
- If city was found in known MO city map (`mo_cities`), used that city key.
- District extraction used broad regex set:
  - municipal okrug
  - settlement
  - `район ...`
  - `... район`
  - AO-prefixed format (`ЦАО, Басманный, ...`)
- Then cleaned garbage tails (`дом`, `ул`, `улица`, `пер`, `бульвар`, `проспект`, `шоссе`, `мкр`, etc.).

Why this mattered:

- Complex addresses like `Московская область, ... мкр ... ул ...` still yielded usable `city` and often `district`.
- Even if district was bad, street extraction often still worked.

### 2.3 Static district mapping (old)

`load_static_district_mapping()` loaded:

- full Moscow district tree (151+ entities and variants),
- MO city map with CIAN subdomain + region id (e.g. Люберцы -> `lyubertsy`, `1753`).

`find_district_id_static()` used:

1. exact match,
2. partial inclusion,
3. suffix-stripped matching (`-ский`, etc.),
4. first-word heuristic.

This gave robust `district[0]` when text quality varied.

### 2.4 Street ID in old repo

Old `find_street_id()`:

1. `geocode-cached` by street text,
2. choose Moscow/MO item,
3. `geocoded-for-search` with coordinates,
4. from `details[]` pick street-like entity (`улица`, `переулок`, `проспект`, ...),
5. fallback to last detail element.

This was runtime-online and worked only while CIAN anti-bot allowed requests.

### 2.5 URL generation strategy (critical)

`create_search_url(...)` built CIAN URLs with the following priority:

1. If district ID resolved -> use `district[0]`.
2. If district failed but city known -> city-wide URL via MO subdomain + `region`.
3. If street exists -> try `street[0]` (Moscow/MO path).
4. If street lookup failed -> fallback to city-wide (`region` only).

Also used compact office type filter:

- `office_type[0]=1-7,11`

and area window:

- `minarea = 0.4 * lot_area`
- `maxarea = 1.6 * lot_area`

This combination is one of the reasons old URLs were stable and productive.

### 2.6 Search-page handling and anti-breakage

Old `get_page()` behavior:

- wait for `document.readyState=complete`,
- close app-download modal (`close_app_download_modal()`),
- for `cat.php`, wait for commercial links,
- scroll to trigger lazy loading,
- detect captcha,
- if captcha -> refresh/recreate browser session and retry.

Old selector strategy for offer links:

- primary: `[data-name="CommercialOfferCard"]`,
- fallback selectors chain if primary failed.

This reduced breakage when CIAN layout changed.

### 2.7 Pagination and offer extraction

Old flow:

1. Parse total offers (`extract_total_offers_count`) via multiple selectors/meta/script fallback.
2. Compute smart pagination (`calculate_smart_pagination`).
3. Parse each selected page.
4. Collect unique offer URLs.
5. Parse individual offers using threaded/tab strategy.

Offer parser extracted:

- area (title/json/fields fallback),
- price and price per sqm (json/html/text fallback),
- address (json/html fallback),
- filtered absurd/invalid offers (short address, wrong area range, etc.).

### 2.8 Concurrency model in old repo

`threaded_parser.py` selected mode by URL count:

- few URLs -> sequential,
- medium/many -> tab-based processing in one driver (`tab_based_parser`),
- failures -> fallback to sequential.

`tab_based_parser.py` had strong defensive logic:

- timeout wrapper for `page_source`,
- session-loss detection (`invalid session id`, `target window closed`, etc.),
- retries,
- periodic tab cleanup,
- periodic driver restart on repeated timeout/memory pressure.

### 2.9 Cache model in old repo

`offers_cache.py` (SQLite):

- key by `(address, lot_area, offer_type)`,
- TTL ~24h,
- stores full offer payload,
- stores and updates `distance_to_lot`,
- has migrations and emergency rebuild logic,
- can recalc district values inside cached payloads.

This made repeated requests fast and resilient to transient CIAN failures.

## 3) Current repo: architecture today

Current parsing for `/market` is no longer only old `main_v2`.

Real path:

1. `bot/handlers/market_analysis.py`: user flow and input collection.
2. `core/geocoder.py`: geocode + normalized address + district/city.
3. `core/market_analyzer.py`: request analogs.
4. `bot/analog_search.py`:
   - Tier-1: local CSV/Sheets filtering (`parser/google_sheets.py`)
   - Tier-2: live CIAN (`parser/live_analog_search.py`) if enabled
5. `parser/live_analog_search.py`:
   - uses `ChromeSingleton`
   - uses `CianParserV2(driver=shared_driver)`
   - parses and caches via `OffersCache`

So the current project is a hybrid:

- old parser mechanics + new bot-centric on-demand architecture.

## 4) What already migrated well from old repo

Already strong in current code:

- `ChromeSingleton` with Xvfb-first mode (anti-headless detection).
- robust `get_page()` + modal close + captcha detection.
- `threaded_parser` + `tab_based_parser` fallback tree.
- `create_search_url()` with district/street/city fallbacks.
- `offers_cache` TTL flow.
- `live_analog_search` fallback strategies:
  - street-only
  - city-wide
  - no-area city-wide

Street-ID pipeline was additionally modernized:

- local SQLite registry (`parser/cian_street_registry.py`),
- external resolver support (`CIAN_STREET_RESOLVER_URL`),
- optional direct CIAN lookup toggle (`CIAN_ENABLE_DIRECT_STREET_LOOKUP`),
- dedicated resolver service (`scripts/cian_street_resolver_service.py`),
- batch builder (`scripts/build_cian_street_registry.py`).

## 5) Main functional gaps vs old behavior

### Gap A: `extract_district_and_city()` in current parser is weaker than old

Current `parser/cian_parser_v2.py` district/city extraction is simplified relative to old regex set.
This reduces success on long MO address strings and uncommon formatting.

Impact:

- weaker `district` extraction,
- more cases falling to city-wide search,
- lower relevance / fewer analogs for edge addresses.

### Gap B: street registry coverage is still low

If local registry has only few streets, parser depends on resolver/direct CIAN.
When direct CIAN is blocked (403/captcha) and resolver misses, `street[0]` is absent.

Impact for cases like `ул. Барыкина`:

- parser logs `HTTP geocode-cached failed ... 403`,
- `street_id` unresolved,
- URL degrades to region-only search.

### Gap C: missing regression suite from old “district extraction” era

Old repo had dedicated district extraction test pack (26 scenarios).
Current repo does not have equivalent full regression set for parser district/city extraction.

Impact:

- regressions in regex logic can slip into production unnoticed.

### Gap D: deployment drift for resolver service

On server we saw real failure mode:

- `cian-street-resolver.service` -> `status=203/EXEC`
- missing/incorrect `ExecStart` target script/path.

This is operational, not algorithmic, but blocks whole street resolver chain.

## 6) What to do so “this project works like old one”

### Step 1: restore old-grade district/city parser in current `CianParserV2`

Action:

- align current `extract_district_and_city()` with old robust version:
  - broader MO markers (`обл московская`, `мо,`, etc.),
  - city extraction patterns for MO,
  - richer district patterns,
  - full garbage-tail cleanup.

Expected result:

- better district capture from complex lines,
- more requests hit `district[0]`,
- fewer “search by whole city only”.

### Step 2: freeze street resolver chain as primary, direct lookup as optional

Action:

- keep `CIAN_ENABLE_DIRECT_STREET_LOOKUP=false` on primary bot host,
- keep resolver-service on localhost or separate node,
- enforce health and auth checks in systemd deployment.

Expected result:

- no dependency on blocked server IP for `geocoded-for-search`,
- predictable street resolution path.

### Step 3: massively build local street registry

Action:

- feed large street lists (Moscow + MO) to `scripts/build_cian_street_registry.py`,
- export JSON snapshots,
- monitor unresolved list and re-run after resolver improvements.

Expected result:

- most requests resolved from local SQLite without network call,
- faster and more stable URL generation.

### Step 4: add regression tests from old address corpus

Action:

- add test module for `extract_district_and_city()` with old tricky cases:
  - municipal okrug,
  - AO + district + street,
  - MO with `г.о.`/`мкр`/`ул.`,
  - no commas, mixed abbreviations.

Expected result:

- parser behavior stops drifting between releases.

### Step 5: tighten observability

Action:

- keep structured logs for:
  - extracted district/city/street,
  - chosen URL strategy (`district`, `street`, `city_wide`, `no_area`),
  - resolver source (`registry`, `external`, `direct`),
  - reason for fallback/captcha/403.

Expected result:

- fast diagnosis for “why this address failed”.

## 7) Why “Барыкина” failed despite existing in CIAN

Technical reason:

1. Street may exist in CIAN dataset.
2. Your current host direct request got blocked (`403`) for geocode endpoint.
3. Local registry did not have this street.
4. Resolver did not return this street either (not in cache / unresolved).
5. Parser had to fall back to city-wide URL without `street[0]`.

So this is not “street does not exist in CIAN”, but “street ID not retrievable from current resolution chain at request time”.

## 8) Minimal “definition of done” for parity with old project

You can treat migration complete when:

1. `extract_district_and_city()` passes extended regression suite (>= old 26 cases + your new complex MO cases).
2. Resolver service is healthy under systemd and used by bot.
3. Street registry has large enough coverage (target: majority of production streets resolved locally).
4. For problematic addresses, logs show deterministic fallback path and non-empty analog result.
5. End-to-end `/market` tests on known addresses (including complex MO microdistrict addresses) complete without manual restarts.

## 9) Quick operational checks (server)

Use these to confirm runtime chain:

```bash
cd /opt/commercial_real_estate
set -euo pipefail
PY=/opt/commercial_real_estate/venv/bin/python3
[ -x "$PY" ] || PY=/opt/commercial_real_estate/ci-venv/bin/python3

systemctl is-active cre-bot
systemctl is-active cian-street-resolver
curl -fsS http://127.0.0.1:8093/health

curl -fsS -X POST http://127.0.0.1:8093/resolve \
  -H 'Authorization: Bearer cian-resolver-token-20260305' \
  -H 'Content-Type: application/json' \
  -d '{"street":"улица Обручева","city":"москва"}'
```

If resolver is `failed` with `203/EXEC`, fix `ExecStart` path/script first; parsing quality work is secondary until service starts.

