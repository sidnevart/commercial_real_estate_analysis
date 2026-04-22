---
name: realty-regression-deploy
description: Use for any deploy that changes geocoder, analog search, CIAN parsing, segment routing, market analysis, or lot evaluation. Enforces exact-case regression, secret checks, and production smoke validation.
---

# Realty Regression Deploy

## Goal
Do not deploy real-estate search logic without replaying real failed addresses.

## Required order
1. Capture exact failing case.
2. Add regression test or record in `data/analog_regressions.jsonl`.
3. Run local `python3` tests for changed modules.
4. Verify runtime secrets in `systemd`.
5. After deploy, run live smoke and inspect `journalctl`.

## Mandatory regression cases
- `Россия, Москва, улица Миклухо-Маклая, 18/2`
- `Россия, Московская область, городской округ Балашиха, деревня Пуршево`
- `Россия, Москва, Холодильный переулок, 3`
- `Московская область, Люберцы, ... ул. Барыкина, 3`
