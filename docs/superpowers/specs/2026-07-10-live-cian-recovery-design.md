# Live CIAN Production Recovery

Date: 2026-07-10

## Goal

Finish the active work from Claude session
`575a7601-4052-4b07-a2bf-d91f98bd968f` and restore the production bot.
The completed system must:

1. start reliably in its Docker production environment;
2. launch a compatible Chrome without a proxy;
3. run a real CIAN search for a previously failing Moscow address;
4. fall back to clearly labeled historical data when live CIAN is unavailable;
5. preserve runtime secrets and pass the project's regression and deployment gates.

The user already chose fresh live data as the primary source, Moscow as the first
region, direct server access before another proxy purchase, and Google Chrome in
the Docker image.

## Recovered State

The prior session left three active tasks:

- persist the server-only `chromium` to `google-chrome-stable` hotfix;
- finish the direct live-CIAN probe;
- add a CSV fallback with an archive warning.

The production environment adds two prerequisites that the session did not close:

- the bot currently restarts because its Telegram SOCKS transport requires
  `aiohttp-socks`, which is absent from the image;
- the deployed checkout is an old Git revision with newer files copied over it,
  so the server is not a reproducible source of truth.

The earlier `exit=137` probe did not prove that `get_driver()` hung. Docker was
restarting the container underneath the probe. Chrome and CIAN must be tested
again after the bot remains healthy.

## Considered Approaches

### 1. Repair the existing Docker production path, then test direct live CIAN

This is the selected approach. It matches the running production topology and the
user's prior choice. The repository becomes the source of truth for dependencies,
the Chrome image, tests, and deploy checks. The server contains only deployed code,
secrets, mutable data, and logs.

### 2. Move production to `/opt` and systemd before fixing search

This would align with part of the existing deployment documentation, but it would
also migrate secrets, process ownership, Chrome display handling, and service
management during an outage. That migration adds risk without answering the live
CIAN question.

### 3. Restore a CSV-only bot

This is the fastest way to return some numbers, but the available CSV files are
from July 2025 and can contain unpublished offers. The user explicitly requested
fresh live data, so CSV-only operation cannot satisfy the goal.

## Design

### Reproducible Docker runtime

The Dockerfile installs `google-chrome-stable` and all Python runtime dependencies,
including the optional Telegram proxy transport actually enabled in production.
Chrome and its driver must be compatible without downloading an unbounded artifact
during a user request. Startup and driver creation must have explicit time budgets
and diagnostic stage logs.

Docker Compose at `/home/n8n/bots/commercial_real_estate_analysis` remains the
production runtime for this recovery. The separate test bot is not a stray process
and must remain untouched. The unused `/opt` systemd copy must not poll Telegram or
be treated as production.

### Live-first search

`analog_search_live_only=true` keeps live CIAN first. The direct route uses
`USE_PROXIES=false`. A live result proceeds through the existing locality, area,
distance, radius, duplicate-link, and unpublished-offer checks before analytics.

The first production proof uses a clean analog cache and an exact regression case.
`Москва, Тверская улица, 12с17` is the primary live case. The required project
matrix also covers Миклухо-Маклая, Пуршево, Холодильный переулок, and Люберцы.

### Historical fallback

The old sale and rent CSV files are operational data, not current listings. When
live CIAN raises its terminal access error or exhausts its bounded search budget,
the search layer may use those files only as a historical benchmark.

The fallback must:

- mark the source as historical and include the snapshot date;
- avoid claiming that unverified rows are active listings;
- retain final unpublished validation for any offer presented as active;
- preserve source metadata through `/market` and `/evaluate` formatting;
- log Tier-1, Tier-2, locality, area, radius, and final-validation counts;
- return the original live error if no relevant historical rows survive.

Tests use small fixtures. Production CSV files stay outside Git and survive deploy
sync as mutable operational data.

### CAPTCHA branch

The previous plan made a solver conditional on a confirmed CAPTCHA. No working
browser reached that condition, and the corresponding task was deleted. This
recovery therefore detects and reports CAPTCHA as a distinct live failure, then
uses the historical fallback. A solver or a new proxy pool requires a separate
decision after the direct route produces a stable, captured CAPTCHA result.

### Failure handling and observability

The bot must distinguish these outcomes:

- Telegram runtime dependency or configuration failure;
- Chrome startup or driver compatibility failure;
- CIAN CAPTCHA or access denial;
- bounded live-search timeout;
- no relevant live offers;
- historical fallback used;
- no relevant historical data.

Logs must not contain proxy, Telegram, SSH, or API credentials. The deployment
preflight checks required secret names and their non-empty runtime presence without
printing values.

## Test and Deployment Gate

Implementation follows vertical test slices:

1. reproduce the Telegram proxy startup failure and add a dependency/preflight
   regression;
2. reproduce Chrome driver creation with a bounded container probe;
3. add a failing public-behavior test for live-error to historical-fallback routing;
4. add source-label and stale-data tests;
5. run changed-module tests with `python3`, then the full non-live unit suite;
6. reset only `data/offers_cache.db` for the analog regression run;
7. replay the mandatory exact addresses and require at least one previously failing
   real address to return non-zero relevant analogs before deployment.

Before deployment, require adequate free disk space and verify the production
runtime secrets. After deployment:

- keep services running unless an explicit error occurs;
- run real `/market` and `/evaluate` Telegram flows;
- allow up to 15 minutes while parsing progress continues;
- monitor logs for timeouts, radius filtering, unpublished offers, duplicate links,
  CAPTCHA, and fallback source labeling.

## Acceptance Criteria

- The repository contains the Google Chrome Docker fix and required proxy transport.
- The production bot stays healthy without a restart loop.
- A bounded Chrome probe reaches a definite success or classified failure.
- A clean-cache live CIAN regression produces non-zero relevant analogs for at
  least one previously failing address before deployment.
- `/market` and `/evaluate` complete with live data, or with an explicit historical
  benchmark when live CIAN returns a classified access failure.
- Historical rows never appear as silently current offers.
- Runtime secrets remain configured and absent from logs and Git.
- Local tests, exact-address regressions, production smoke, and log monitoring pass.

## Out of Scope

- redesigning daily Torgi parsing or scheduler ownership;
- changing real-estate formulas;
- buying another proxy pool;
- automated CAPTCHA solving without a confirmed CAPTCHA and separate approval;
- deleting the independent test bot or unrelated server workloads.
