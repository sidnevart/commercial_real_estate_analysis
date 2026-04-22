---
name: cian-stale-data-hygiene
description: Use this when unpublished, duplicate, old, or stale CIAN offers appear in analog results from CSV, offers_cache.db, or live parsing.
---

# CIAN Stale Data Hygiene

## Purpose

Prevent dead CIAN listings and stale cache entries from contaminating valuation output.

## Workflow

1. Determine the source of each bad offer: CSV, `data/offers_cache.db`, or fresh live parsing.
2. Validate the CIAN URL at runtime before treating the offer as active.
3. For a targeted cleanup, prune only the affected source. Do not wipe unrelated registries or user data.
4. When cache isolation is required, reset `data/offers_cache.db` only.
5. Add a regression that proves unpublished or duplicate links do not survive final validation.

## Deploy checks

After deploy, inspect logs for:

- unpublished offer rejection;
- duplicate link rejection;
- final validation count;
- live parse progress rather than silent fallback to stale data.

Never commit generated CSV/XLSX files or local cache databases as part of this cleanup.
