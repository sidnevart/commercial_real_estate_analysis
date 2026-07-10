# Bot Stability Design

Date: 2026-07-10

## Goal

Make the three production-critical paths reliable and observable:

1. daily `main_v2` parsing from Torgi through CIAN into the existing Google Sheets worksheets;
2. `/market` analysis;
3. `/evaluate` lot evaluation.

The project must support both direct access and the authenticated proxy pool from `proxies.txt` / `PROXY_FILE`.

## Observed Failures

- The supplied proxy file and the repository `proxies.txt` are identical. All 10 proxies passed TCP, `api.ipify.org`, and CIAN checks when tested outside the restricted sandbox. The earlier `0/10` result was caused by the sandbox rejecting outbound connections to the proxy port.
- Chrome 149.0.7827.201 is installed, but `parser/driver_pool.py` and `parser/cian_parser_v2.py` allow `undetected-chromedriver` to select a ChromeDriver for major version 150. The daily parser therefore fails before processing lots.
- `pproxy` is declared in `requirements.txt` but is absent from the active `ci-venv`, so the authenticated forwarder fallback cannot start.
- The Chrome warm-up treats a short valid response from `httpbin.org/user-agent` as a failed driver, and the MV3 proxy path currently cannot prove that proxy authentication succeeded before continuing.
- CIAN listing requests can spend the full per-address timeout across several fallback URLs and eventually lose the renderer/session, producing `invalid session id` or renderer disconnect errors.
- `scheduler_v2 --test` reports process success even when `main_v2` returns an error.
- Google Sheets authentication and header updates work locally, while the current Torgi endpoint returned no usable pages during the diagnostic run. This must be reported distinctly from Chrome and Sheets failures.

## Recommended Architecture

### Shared browser runtime

Introduce a small shared driver factory/runtime contract used by `ChromeSingleton`, `CianParserV2`, and `driver_pool`:

- detect the installed Chrome major version once;
- pass that major version explicitly to UC for every driver creation;
- centralize headless/Xvfb selection and capability flags;
- centralize proxy acquisition, cleanup, and health metadata;
- retain one logical browser owner for on-demand flows and a bounded single-driver path for the daily parser.

The existing UC/Selenium stack remains in place because it is already integrated with CIAN parsing and anti-bot handling. A browser-stack migration is out of scope.

### Proxy transport

- Make `pproxy` an enforced runtime dependency for the forwarder fallback.
- Keep MV3 extension mode as the primary `auto` mode only if startup health confirms that the extension authenticated successfully.
- Use forwarder mode as the deterministic fallback for authenticated proxies.
- Fail closed for a requested proxy mode: never silently continue without a proxy after proxy setup fails.
- Record proxy key, route status, and exit-IP status without logging credentials.

### CIAN search budget and diagnostics

- Keep the existing exact/street/city/region fallback order.
- Bound the total fallback budget per deal type/address so one address cannot consume the entire daily run.
- Detect captcha, access-denied pages, renderer disconnects, and empty listing HTML as separate outcomes.
- Retry only retryable browser/session failures; stop early on deterministic empty/blocked responses.
- Preserve enough diagnostic metadata for `reports/` and `problems.md` without storing secrets.

### Daily parser and Google Sheets

- Keep `lots_all`, `cian_sale_all`, and `cian_rent_all` as the output contract.
- Make source-fetch, CIAN parse, Sheets write, and formatting outcomes explicit in the run result.
- A test run exits non-zero when a required stage fails.
- A production run sends an admin alert for source failure, browser failure, or Sheets write failure; zero newly fetched lots is not silently treated as a healthy parse.
- Preserve deduplication and existing retry behavior.

## Testing Strategy

Run the following locally after implementation:

1. unit suite without E2E;
2. proxy liveness using the supplied file, outside restricted network conditions when required;
3. Chrome smoke without proxies;
4. Chrome smoke through an authenticated proxy, including exit-IP verification;
5. one live CIAN analog flow on a clean analog cache;
6. daily parser test mode with the real Google Sheets credentials and an explicit non-zero/error result check;
7. real Telegram `/market` and `/evaluate` flows through the configured test bot;
8. scheduler/cron-like startup and failure propagation.

Acceptance requires that `/market` and `/evaluate` complete their conversational flows, the daily path either writes fetched records to Google Sheets or reports the precise external source failure, and no driver mismatch, silent direct fallback, or false-green scheduler result remains.

## Out Of Scope

- replacing Torgi or CIAN as external data sources;
- changing Google Sheets worksheet names or business calculations;
- redesigning Telegram conversations;
- reverting unrelated dirty-worktree changes;
- claiming Torgi is fixed if the upstream endpoint remains unavailable after the project-side retries and proxy/direct checks.

## Operator Handoff

If an external dependency remains unavailable after code-side fixes, write the exact command, endpoint, observed status, and required operator action to `problems.md`.
