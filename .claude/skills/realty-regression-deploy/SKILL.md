---
name: realty-regression-deploy
description: Use this before any deploy or production change that touches geocoder, analog search, CIAN parsing, segment routing, market analysis, lot evaluation, runtime secrets, or Telegram bot behavior in this repository.
---

# Realty Regression Deploy

## Goal

Prevent production regressions in real-estate search and evaluation flows by replaying the exact cases that failed before and by checking the real systemd runtime, not only local files.

## Required order

1. Capture the exact failing user flow, address, URL, or log snippet.
2. Add the case to a focused regression test or to `data/analog_regressions.jsonl`.
3. Reset only analog search cache when isolation needs a clean run: `data/offers_cache.db`.
4. Run local Python tests for changed modules before deploy.
5. Verify secrets in the target runtime environment through systemd or the deployed `.env`.
6. Deploy only after green tests.
7. After deploy, run a real smoke flow and inspect `journalctl -u cre-bot.service`.

## Mandatory regression cases

Always include these when the changed code can affect geocoder, CIAN, analog selection, or market/evaluation output:

- `Россия, Москва, улица Миклухо-Маклая, 18/2`
- `Россия, Московская область, городской округ Балашиха, деревня Пуршево`
- `Россия, Москва, Холодильный переулок, 3`
- `Московская область, Люберцы, ул. Барыкина, 3`

## Runtime checks

Check for these failure classes in logs after deploy:

- live analog search timeout;
- radius filter removing all relevant offers;
- unpublished or stale CIAN offers;
- duplicate CIAN links;
- fallback behavior caused by missing `YANDEX_GEOCODER_API_KEY` or `GPT_TUNNEL_API_KEY`.

Do not print secret values. Report only whether a required variable is present or missing.
