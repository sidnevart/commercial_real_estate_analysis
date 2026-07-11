#!/usr/bin/env bash
set -euo pipefail

# Install as an SSH authorized_keys forced command for a dedicated deploy key.
# Only this repository's immutable GHCR digest can enter its fixed namespace.

NAMESPACE="sidnevart-cre-prod"
PROJECT_NAME="sidnevart-cre-prod"
IMAGE_REPOSITORY="ghcr.io/sidnevart/commercial_real_estate_analysis"
ROOT="$HOME/.local/share/$NAMESPACE"
CONFIG_ROOT="$HOME/.config/$NAMESPACE"
STATE_DIR="$ROOT/state"
COMPOSE_FILE="$ROOT/docker-compose.prod.yml"
SENTINEL="$ROOT/.namespace-id"
EXPECTED_SENTINEL="commercial-real-estate-analysis:$NAMESPACE:v1"

die() {
  printf 'gateway rejected request: %s\n' "$1" >&2
  exit 64
}

test -d "$ROOT" || die "namespace is not bootstrapped"
test -f "$SENTINEL" || die "namespace sentinel is missing"
[[ "$(<"$SENTINEL")" == "$EXPECTED_SENTINEL" ]] || die "namespace sentinel mismatch"
test -f "$COMPOSE_FILE" || die "production compose is missing"
test -s "$CONFIG_ROOT/runtime.env" || die "runtime environment is missing"
test -s "$CONFIG_ROOT/google-auth/sa_gsheet.json" || die "Google credentials are missing"

export STATE_DIR CONFIG_ROOT
export RUNTIME_ENV_FILE="$CONFIG_ROOT/runtime.env"
export GOOGLE_AUTH_DIR="$CONFIG_ROOT/google-auth"

compose() {
  docker compose \
    --project-name "$PROJECT_NAME" \
    --env-file "$RUNTIME_ENV_FILE" \
    -f "$COMPOSE_FILE" "$@"
}

read_current_image() {
  local value=""
  if [[ -s "$ROOT/current-image" ]]; then
    IFS= read -r value <"$ROOT/current-image"
  fi
  printf '%s' "$value"
}

write_image() {
  local destination="$1"
  local value="$2"
  local temporary="${destination}.next"
  printf '%s\n' "$value" >"$temporary"
  chmod 600 "$temporary"
  mv "$temporary" "$destination"
}

wait_healthy() {
  local container health
  container="$(compose ps -q bot)"
  test -n "$container" || return 1
  for _ in $(seq 1 24); do
    health="$(docker inspect --format='{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' "$container")"
    [[ "$health" == "healthy" ]] && return 0
    [[ "$health" == "unhealthy" ]] && return 1
    sleep 5
  done
  return 1
}

activate_image() {
  local image="$1"
  export BOT_IMAGE="$image"
  compose pull bot
  compose run --rm --no-deps bot python scripts/check_runtime.py
  compose run --rm --no-deps bot python scripts/check_external_identities.py --google-write
  compose run --rm --no-deps bot python scripts/check_chrome_ready.py --timeout 180
  compose up -d --no-deps --force-recreate bot
  wait_healthy
}

deploy_digest() {
  local digest="$1" image previous
  [[ "$digest" =~ ^sha256:[0-9a-f]{64}$ ]] || die "invalid image digest"
  image="$IMAGE_REPOSITORY@$digest"
  previous="$(read_current_image)"

  if ! activate_image "$image"; then
    if [[ "$previous" == "$IMAGE_REPOSITORY"@sha256:* ]]; then
      printf 'new image failed; restoring previous digest\n' >&2
      activate_image "$previous" || die "new image and rollback both failed"
    fi
    die "new image did not become healthy"
  fi

  if [[ -n "$previous" && "$previous" != "$image" ]]; then
    write_image "$ROOT/previous-image" "$previous"
  fi
  write_image "$ROOT/current-image" "$image"
  printf 'deployed %s\n' "$digest"
}

rollback() {
  local previous current
  test -s "$ROOT/previous-image" || die "no previous image is recorded"
  previous="$(<"$ROOT/previous-image")"
  [[ "$previous" =~ ^${IMAGE_REPOSITORY}@sha256:[0-9a-f]{64}$ ]] || die "invalid rollback image"
  current="$(read_current_image)"
  activate_image "$previous" || die "rollback image did not become healthy"
  write_image "$ROOT/current-image" "$previous"
  [[ -n "$current" ]] && write_image "$ROOT/previous-image" "$current"
  printf 'rollback complete\n'
}

status() {
  local current container health="absent"
  current="$(read_current_image)"
  export BOT_IMAGE="${current:-$IMAGE_REPOSITORY@sha256:$(printf '0%.0s' {1..64})}"
  container="$(compose ps -q bot 2>/dev/null || true)"
  if [[ -n "$container" ]]; then
    health="$(docker inspect --format='{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$container")"
  fi
  printf 'namespace=%s health=%s image=%s\n' "$NAMESPACE" "$health" "${current:-none}"
}

COMMAND="${SSH_ORIGINAL_COMMAND:-${*:-}}"
case "$COMMAND" in
  deploy\ sha256:*) deploy_digest "${COMMAND#deploy }" ;;
  rollback) rollback ;;
  status) status ;;
  *) die "allowed commands: deploy <digest>, rollback, status" ;;
esac
