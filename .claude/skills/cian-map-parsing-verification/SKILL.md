---
name: cian-map-parsing-verification
description: Use this when testing or debugging CIAN map URLs, nearby offers around a map center, live CIAN parsing correctness, radius filtering, or whether parsed offers are actually close to a supplied CIAN map link.
---

# CIAN Map Parsing Verification

## Purpose

Verify that a CIAN map URL can be used as a ground-truth neighborhood probe for nearby offers. The important question is not only whether parsing returns objects, but whether returned objects are near the map center and satisfy the URL filters.

## Inputs

Accept a CIAN map URL such as:

```text
https://www.cian.ru/map/?deal_type=rent&engine_version=2&maxarea=150&minarea=40&offer_type=offices&office_type%5B0%5D=1&region=1&zoom=15&center=55.64996824884098,37.50726332422343
```

Extract and report:

- `center` latitude and longitude;
- `zoom`;
- `deal_type`;
- `offer_type`;
- `office_type`;
- `minarea` and `maxarea`;
- `region`.

## Verification workflow

1. Parse the URL with `urllib.parse`, not with string slicing.
2. Convert `center` into `(lat, lon)` floats. In the example above the center is `55.64996824884098,37.50726332422343`.
3. Run the repository's existing CIAN live parsing/search path when possible. Prefer existing parser functions and smoke scripts over creating a parallel parser.
4. If direct browser validation is needed, use Playwright or Selenium and inspect network/DOM output, but do not depend on screenshots alone.
5. For each parsed offer with coordinates, calculate distance from the map center using the repository's existing distance helper or a geodesic formula.
6. Treat the map URL as a neighborhood probe:
   - at zoom 15, nearby candidates should generally be within roughly 1-2 km of the center;
   - if the project radius setting is stricter, use the project radius as the pass/fail threshold;
   - offers with unknown coordinates must be separated from confirmed nearby offers.
7. Confirm filters:
   - rent versus sale matches `deal_type`;
   - commercial office category matches `offer_type=offices`;
   - area falls within `minarea` and `maxarea` when area is available;
   - final offer links are unique and active.

## Recommended local commands

Start with targeted tests:

```bash
pytest tests/test_live_analog_search.py tests/e2e/test_radius_filtering.py -q
```

For a manual probe, create or use a temporary script that imports existing parser/search functions and prints only:

- CIAN URL used;
- total parsed offers;
- count with coordinates;
- nearest 10 offers with distance, area, price, and URL;
- rejected offers grouped by reason.

Do not print tokens, cookies, `.env` values, or Telegram credentials.

## Pass criteria

The verification passes only when:

- at least one active offer is parsed from the live path or a documented CIAN-side empty result explains why none are available;
- confirmed nearby offers are within the expected radius from the map center;
- URL filters match the returned offer metadata;
- no duplicate or unpublished CIAN links remain in final accepted offers;
- the result is saved as a regression case if it covers a previous failure.

## When results are ambiguous

If CIAN's map UI shows points but the parser returns none:

1. Check whether the parser URL differs from the supplied map URL.
2. Check anti-bot, pagination, and lazy-loaded network responses.
3. Check whether offer cards have coordinates hidden behind a separate API response.
4. Capture the exact generated URL, parser logs, and one offer link visible in the browser.
5. Add the case to `data/analog_regressions.jsonl` before changing shared parser logic.
