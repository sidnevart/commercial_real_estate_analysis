---
name: cian-analog-search-guardrails
description: Use when CIAN analog search returns too few results, skips live search incorrectly, or collapses after locality, area, or radius filters. Especially relevant for Tier-1 CSV versus Tier-2 live gating and sparse Moscow region scenarios.
---

# CIAN Analog Search Guardrails

## Goal
Prevent false `0-1` analog outcomes caused by pipeline ordering, CSV over-trust, or segment-incorrect fallback.

## Rules
1. Tier-1 sufficiency must be relevance-aware, not raw-count aware.
2. After locality, area, and radius there must be a second gate for live top-up.
3. Segment policy must differ:
   - `office/retail`: stricter locality
   - `warehouse/industrial`: physical proximity matters more than municipal border
   - `building`: conservative sparse fallback
4. Radius fallback must be segment-aware.
5. Broad Moscow-region results are acceptable upstream; final relevance is decided by distance, radius, and locality.

## Workflow
1. Log stage counts: Tier-1, Tier-2, after locality, after area, after radius, after final validation.
2. Detect false sufficiency: CSV says enough, radius leaves too few, live did not start.
3. Fix in this order:
   - area-aware Tier-1 gate
   - post-filter live top-up
   - segment-aware locality and sparse-radius fallback

## Mandatory smoke cases
- `Пуршево / warehouse / 1000-1200 м²`
- `Миклухо-Маклая / office / 3500 м²`
- `Холодильный, 3 / office rent`
