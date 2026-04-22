# AGENTS Rules

## Deploy Gate (Mandatory)
- Before any deploy to server, run automatic tests locally with `python3`.
- Include regression scenarios where the bot previously failed (addresses/flows from recent logs).
- If such scenarios are unknown, request them from the user first, then add them to test run.
- Deploy is allowed only after green tests for changed modules and smoke checks.
- Before any deploy of API-dependent logic, verify required secrets are present in the target runtime environment, not just in local files.
- For this project, always re-check bot/runtime secrets before debugging or deploying external integrations; missing or expired API keys must be treated as a primary failure cause.

## Runtime Verification (Mandatory)
- After deploy, do not stop services unless there is a real error.
- Run smoke flow in bot and monitor `journalctl` for:
  - timeout in live analog search,
  - radius filter behavior,
  - unpublished CIAN offers,
  - duplicate offer links.
- Real CIAN/TG smoke may take up to 15 minutes; do not treat a long run as hung while logs still show parsing progress.
- During smoke, keep watching logs for batch/page/offer progress; only interrupt when logs are stale for several minutes or an explicit error appears.
- If unstable behavior appears, capture log lines and fix before next deploy.

## Secrets And API Discipline (Mandatory)
- Never assume `config.yaml` is the source of truth for secrets; check `systemd` environment and runtime behavior.
- If a feature depends on an external API, verify both:
- the secret is configured in the running service,
- the API-backed path actually works in smoke tests/logs after deploy.
- If logs show degraded fallback behavior and the primary API key is missing, fix the secret configuration before changing business logic further.

## Active Analog Search Plan (Mandatory)
- First isolate failures with a targeted reset of analog cache only: `data/offers_cache.db`, not unrelated registries.
- Collect broken addresses and flows from logs / failed E2E artifacts into a local regression list before changing logic.
- Re-run the exact failing addresses after each fix, preferably once locally and once on the server against the running bot stack.
- For Moscow and Moscow region addresses, verify the whole chain: geocoder -> street/district resolution -> live CIAN URL -> parsed offers -> distance backfill -> radius filter.
- If `street[0]` returns broad Moscow-region results, treat final distance/radius filtering as the deciding relevance layer.
- Before deploy, make sure at least one previously failing real address now returns non-zero analogs on a clean cache.
