#!/usr/bin/env bash
set -euo pipefail

# Thin client for the forced-command production gateway. It cannot select a
# remote directory or execute arbitrary server commands.

IMAGE_DIGEST="${1:-}"
: "${DEPLOY_GATEWAY_HOST:?DEPLOY_GATEWAY_HOST is required}"
: "${DEPLOY_GATEWAY_USER:?DEPLOY_GATEWAY_USER is required}"

if [[ ! "$IMAGE_DIGEST" =~ ^sha256:[0-9a-f]{64}$ ]]; then
  echo "usage: $0 sha256:<64 lowercase hex chars>" >&2
  exit 2
fi

DEPLOY_GATEWAY_PORT="${DEPLOY_GATEWAY_PORT:-22}"
SSH_OPTS=(
  -p "$DEPLOY_GATEWAY_PORT"
  -o BatchMode=yes
  -o ConnectTimeout=20
  -o StrictHostKeyChecking=yes
)
if [[ -n "${DEPLOY_SSH_KEY:-}" ]]; then
  SSH_OPTS+=(-i "$DEPLOY_SSH_KEY")
fi

ssh "${SSH_OPTS[@]}" \
  "$DEPLOY_GATEWAY_USER@$DEPLOY_GATEWAY_HOST" \
  "deploy $IMAGE_DIGEST"
