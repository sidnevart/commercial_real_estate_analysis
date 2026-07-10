#!/usr/bin/env bash
set -euo pipefail

# Compatibility entrypoint. Production uses the canonical Docker deploy path.
# Configure SSH key access before running this wrapper.

: "${SSH_HOST:?Set SSH_HOST for the production Docker host}"

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
export DEPLOY_HOST="$SSH_HOST"
export DEPLOY_USER="${SSH_USER:-n8n}"
export DEPLOY_SSH_PORT="${SSH_PORT:-22}"
export APP_DIR="${DEPLOY_PATH:-/home/n8n/bots/commercial_real_estate_analysis}"

exec "$REPO_ROOT/scripts/deploy.sh"
