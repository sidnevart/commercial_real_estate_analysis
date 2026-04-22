---
name: cian-analog-search-guardrails
description: Use this whenever CIAN analog search returns too few results, skips live search, collapses after locality/area/radius filters, or changes Tier-1 CSV versus Tier-2 live search behavior.
---

# CIAN Analog Search Guardrails

## Purpose

Keep analog search useful in sparse Moscow and Moscow-region cases. The system should prefer relevant nearby offers over empty results caused by over-strict early filters.

## Diagnostic workflow

1. Identify whether the result came from Tier-1 CSV, cached live offers, or fresh live CIAN parsing.
2. If CSV returns fewer than the configured threshold, verify live search is attempted unless explicitly disabled.
3. For Moscow region cases, inspect the whole chain:
   - geocoder result;
   - locality, district, and street extraction;
   - generated CIAN URL;
   - parsed offer count;
   - distance backfill;
   - final radius filter.
4. If broad `street[0]` CIAN search is used, treat final distance/radius filtering as the relevance layer.
5. Do not fix sparse results by globally weakening filters without a regression case.

## Regression expectations

- Clean-cache runs should return non-zero analogs for at least one previously failing real address before deploy.
- Logs should show why each offer was accepted or rejected when source debug is enabled.
- Final analogs must include unique live CIAN links and distance information when coordinates are available.
