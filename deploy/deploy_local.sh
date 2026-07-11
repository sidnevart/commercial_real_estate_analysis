#!/usr/bin/env bash
set -euo pipefail

# Compatibility name for the restricted digest-only deploy client.
REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
exec "$REPO_ROOT/scripts/deploy.sh" "$@"
