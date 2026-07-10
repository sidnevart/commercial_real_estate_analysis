#!/usr/bin/env bash
set -euo pipefail

# Canonical Docker production deploy. Operational state and secrets stay on the
# target host; a new image is built and proven before the running bot is replaced.

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

REQUIRED_VARS=(DEPLOY_HOST DEPLOY_USER APP_DIR)
for var in "${REQUIRED_VARS[@]}"; do
  if [[ -z "${!var:-}" ]]; then
    echo -e "${RED}ERROR: $var is not set${NC}" >&2
    exit 1
  fi
done

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$REPO_ROOT"

COMPOSE_FILE="${COMPOSE_FILE:-docker-compose.yml}"
SSH_TARGET="${DEPLOY_USER}@${DEPLOY_HOST}"
DEPLOY_SSH_KEY="${DEPLOY_SSH_KEY:-}"
DEPLOY_SSH_PORT="${DEPLOY_SSH_PORT:-22}"
MIN_FREE_KB="${MIN_FREE_KB:-4194304}"
REGRESSION_TIMEOUT_SEC="${REGRESSION_TIMEOUT_SEC:-480}"
REGRESSION_ADDRESSES='Москва, Тверская улица, 12с17||Москва, Миклухо-Маклая, 18/2||Россия, Московская область, городской округ Балашиха, деревня Пуршево||Москва, Холодильный переулок, 3||Люберцы, улица Барыкина, 3'

SSH_OPTS=(-p "$DEPLOY_SSH_PORT" -o BatchMode=yes -o ConnectTimeout=20 -o StrictHostKeyChecking=accept-new)
if [[ -n "$DEPLOY_SSH_KEY" ]]; then
  SSH_OPTS+=(-i "$DEPLOY_SSH_KEY")
fi

RSYNC_SSH="ssh -p $DEPLOY_SSH_PORT -o BatchMode=yes -o ConnectTimeout=20 -o StrictHostKeyChecking=accept-new"
if [[ -n "$DEPLOY_SSH_KEY" ]]; then
  RSYNC_SSH+=" -i $DEPLOY_SSH_KEY"
fi

if [[ -x ci-venv/bin/python ]]; then
  PYTHON_BIN="ci-venv/bin/python"
elif [[ -x .venv/bin/python ]]; then
  PYTHON_BIN=".venv/bin/python"
elif [[ -x venv/bin/python ]]; then
  PYTHON_BIN="venv/bin/python"
else
  PYTHON_BIN="python3"
fi

echo -e "${GREEN}=== Safe Docker production deploy ===${NC}"
echo "Target: ${SSH_TARGET}:${APP_DIR}"

echo -e "${YELLOW}[1/8] Local non-live test gate${NC}"
"$PYTHON_BIN" -m pytest -q tests \
  --ignore=tests/e2e \
  --ignore=tests/test_multipage.py \
  --ignore=tests/test_main_v2_e2e.py \
  -m "not e2e"

echo -e "${YELLOW}[2/8] Exact-address live gate on a clean analog cache${NC}"
ANALOG_SEARCH_LIVE_ONLY=true USE_PROXIES=false \
  "$PYTHON_BIN" scripts/run_address_regression.py \
  --addresses "$REGRESSION_ADDRESSES" \
  --timeout "$REGRESSION_TIMEOUT_SEC" \
  --clean-cache \
  --require-live \
  --no-reports

echo -e "${YELLOW}[3/8] SSH and target preflight${NC}"
ssh "${SSH_OPTS[@]}" "$SSH_TARGET" "mkdir -p '$APP_DIR' '$APP_DIR/logs' '$APP_DIR/data' '$APP_DIR/bot_data'"

echo -e "${YELLOW}[4/8] Sync immutable application files${NC}"
rsync -az --delete \
  -e "$RSYNC_SSH" \
  --exclude='.git/' \
  --exclude='.github/' \
  --exclude='*.pyc' \
  --exclude='__pycache__/' \
  --exclude='.pytest_cache/' \
  --exclude='.env' \
  --exclude='.env.local' \
  --exclude='venv/' \
  --exclude='.venv/' \
  --exclude='ci-venv/' \
  --exclude='logs/' \
  --exclude='bot_data/' \
  --exclude='data/*.db' \
  --exclude='data/daily_counter.json' \
  --exclude='google-auth/' \
  --exclude='proxies.txt' \
  --exclude='proxies_cian.txt' \
  --exclude='proxies_torgi.txt' \
  --exclude='cian_sale_all.csv' \
  --exclude='cian_rent_all.csv' \
  --exclude='*.xlsx' \
  --exclude='*.log' \
  ./ "$SSH_TARGET:$APP_DIR/"

echo -e "${YELLOW}[5/8] Runtime state, secrets, archive, and disk preflight${NC}"
ssh "${SSH_OPTS[@]}" "$SSH_TARGET" bash -s -- \
  "$APP_DIR" "$MIN_FREE_KB" <<'REMOTE_PREFLIGHT'
set -euo pipefail
APP_DIR="$1"
MIN_FREE_KB="$2"
cd "$APP_DIR"

test -s .env
test -s google-auth/sa_gsheet.json
test -s cian_sale_all.csv
test -s cian_rent_all.csv
test -s historical_cian_snapshots.json

python3 - <<'PY'
import hashlib
import json
from pathlib import Path

required = ("TELEGRAM_BOT_TOKEN", "YANDEX_GEOCODER_API_KEY", "GPT_TUNNEL_API_KEY")
values = {}
for raw_line in Path(".env").read_text(encoding="utf-8").splitlines():
    line = raw_line.strip()
    if not line or line.startswith("#") or "=" not in line:
        continue
    key, value = line.split("=", 1)
    value = value.strip()
    if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
        value = value[1:-1].strip()
    values[key.strip()] = value
missing = [key for key in required if not values.get(key)]
if missing:
    raise SystemExit("missing non-empty runtime keys: " + ", ".join(missing))

manifest = json.loads(Path("historical_cian_snapshots.json").read_text(encoding="utf-8"))
for filename in ("cian_sale_all.csv", "cian_rent_all.csv"):
    expected = manifest.get(filename, {}).get("sha256", "")
    actual = hashlib.sha256(Path(filename).read_bytes()).hexdigest()
    if not expected or actual != expected:
        raise SystemExit(f"historical snapshot checksum mismatch: {filename}")
print("runtime secrets and historical snapshots: OK")
PY

FREE_KB="$(df -Pk "$APP_DIR" | awk 'NR==2 {print $4}')"
if [[ -z "$FREE_KB" || "$FREE_KB" -lt "$MIN_FREE_KB" ]]; then
  echo "insufficient disk space: ${FREE_KB:-unknown} KiB free, need ${MIN_FREE_KB} KiB" >&2
  exit 1
fi
echo "disk preflight: ${FREE_KB} KiB free"
REMOTE_PREFLIGHT

echo -e "${YELLOW}[6/8] Build and prove the new image before replacement${NC}"
ssh "${SSH_OPTS[@]}" "$SSH_TARGET" bash -s -- \
  "$APP_DIR" "$COMPOSE_FILE" "$REGRESSION_TIMEOUT_SEC" <<'REMOTE_BUILD'
set -euo pipefail
APP_DIR="$1"
COMPOSE_FILE="$2"
REGRESSION_TIMEOUT_SEC="$3"
cd "$APP_DIR"

if docker compose version >/dev/null 2>&1; then
  DC=(docker compose)
else
  DC=(docker-compose)
fi

OLD_CONTAINER="$("${DC[@]}" -f "$COMPOSE_FILE" ps -q bot 2>/dev/null || true)"
OLD_IMAGE=""
if [[ -n "$OLD_CONTAINER" ]]; then
  OLD_IMAGE="$(docker inspect --format='{{.Image}}' "$OLD_CONTAINER" 2>/dev/null || true)"
fi
printf '%s' "$OLD_IMAGE" > .deploy_previous_bot_image

"${DC[@]}" -f "$COMPOSE_FILE" build bot
"${DC[@]}" -f "$COMPOSE_FILE" run --rm --no-deps bot python -m core.healthcheck
"${DC[@]}" -f "$COMPOSE_FILE" run --rm --no-deps bot python scripts/check_runtime.py
"${DC[@]}" -f "$COMPOSE_FILE" run --rm --no-deps bot \
  python scripts/check_chrome_ready.py --timeout 180
"${DC[@]}" -f "$COMPOSE_FILE" run --rm --no-deps bot \
  python scripts/run_address_regression.py \
  --addresses 'Москва, Тверская улица, 12с17' \
  --timeout "$REGRESSION_TIMEOUT_SEC" \
  --clean-cache \
  --require-live \
  --no-reports
REMOTE_BUILD

echo -e "${YELLOW}[7/8] Replace bot container without stopping unrelated services${NC}"
ssh "${SSH_OPTS[@]}" "$SSH_TARGET" bash -s -- \
  "$APP_DIR" "$COMPOSE_FILE" <<'REMOTE_UP'
set -euo pipefail
APP_DIR="$1"
COMPOSE_FILE="$2"
cd "$APP_DIR"

if docker compose version >/dev/null 2>&1; then
  DC=(docker compose)
else
  DC=(docker-compose)
fi

"${DC[@]}" -f "$COMPOSE_FILE" up -d --no-deps bot

BOT_CONTAINER="$("${DC[@]}" -f "$COMPOSE_FILE" ps -q bot)"
for _ in $(seq 1 18); do
  HEALTH="$(docker inspect --format='{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' "$BOT_CONTAINER")"
  if [[ "$HEALTH" == "healthy" ]]; then
    echo "bot health: healthy"
    exit 0
  fi
  if [[ "$HEALTH" == "unhealthy" ]]; then
    break
  fi
  sleep 5
done

"${DC[@]}" -f "$COMPOSE_FILE" logs --tail=120 bot
OLD_IMAGE="$(cat .deploy_previous_bot_image 2>/dev/null || true)"
NEW_IMAGE="$("${DC[@]}" -f "$COMPOSE_FILE" images -q bot 2>/dev/null || true)"
IMAGE_REF=""
if [[ -n "$NEW_IMAGE" ]]; then
  IMAGE_REF="$(docker image inspect --format='{{index .RepoTags 0}}' "$NEW_IMAGE" 2>/dev/null || true)"
fi
if [[ -n "$OLD_IMAGE" && -n "$IMAGE_REF" ]]; then
  echo "new bot is unhealthy; restoring previous image"
  docker tag "$OLD_IMAGE" "$IMAGE_REF"
  "${DC[@]}" -f "$COMPOSE_FILE" up -d --no-deps --force-recreate bot
fi
exit 1
REMOTE_UP

echo -e "${YELLOW}[8/8] Initial production log smoke${NC}"
ssh "${SSH_OPTS[@]}" "$SSH_TARGET" \
  "cd '$APP_DIR' && docker compose -f '$COMPOSE_FILE' logs --since=10m --tail=200 bot"

echo -e "${GREEN}Deploy completed. Run real /market and /evaluate flows and monitor logs for up to 15 minutes.${NC}"
