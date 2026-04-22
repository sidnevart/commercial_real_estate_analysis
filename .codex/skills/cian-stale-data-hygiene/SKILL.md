---
name: cian-stale-data-hygiene
description: Use when unpublished or stale CIAN offers leak into analog results from Tier-1 CSV, offers_cache.db, or old live results. Covers runtime validation, targeted pruning, and stale-data regression handling.
---

# CIAN Stale Data Hygiene

## Goal
Stop stale URLs from reaching final analytics and gradually clean them out of local data sources.

## Rules
1. Search listing is not a valid analog.
2. Tier-1 is never the final truth.
3. Final unpublished validation is mandatory.
4. Runtime fix and data fix are different; both may be needed.

## Workflow
1. Prove the stale source: `live`, `offers_cache`, or `csv`.
2. Add or verify runtime final validation.
3. If source is CSV, do targeted prune of exact IDs or URLs.
4. Save the address in regression registry.
