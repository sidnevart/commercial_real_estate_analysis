#!/usr/bin/env bash
set -euo pipefail

# Run once as the intended deployment account. It creates only this fixed
# namespace and refuses to adopt an existing unmarked directory.

NAMESPACE="sidnevart-cre-prod"
ROOT="$HOME/.local/share/$NAMESPACE"
CONFIG_ROOT="$HOME/.config/$NAMESPACE"
SENTINEL="$ROOT/.namespace-id"
EXPECTED_SENTINEL="commercial-real-estate-analysis:$NAMESPACE:v1"
SOURCE_ROOT="$(cd "$(dirname "$0")/.." && pwd)"

if [[ -e "$ROOT" && ! -f "$SENTINEL" ]]; then
  echo "refusing existing unmarked namespace: $ROOT" >&2
  exit 1
fi
if [[ -f "$SENTINEL" && "$(<"$SENTINEL")" != "$EXPECTED_SENTINEL" ]]; then
  echo "refusing namespace with a different sentinel" >&2
  exit 1
fi

mkdir -p \
  "$ROOT/state/logs" \
  "$ROOT/state/data" \
  "$ROOT/state/bot_data" \
  "$ROOT/state/runtime" \
  "$CONFIG_ROOT/google-auth" \
  "$HOME/.local/bin"
printf '%s\n' "$EXPECTED_SENTINEL" >"$SENTINEL"
install -m 0644 "$SOURCE_ROOT/docker-compose.prod.yml" "$ROOT/docker-compose.prod.yml"
install -m 0755 "$SOURCE_ROOT/deploy/isolated_gateway.sh" "$HOME/.local/bin/$NAMESPACE-gateway"

cat <<EOF
Isolated namespace created at: $ROOT
Secrets must be installed manually with mode 600 at:
  $CONFIG_ROOT/runtime.env
  $CONFIG_ROOT/google-auth/sa_gsheet.json

Restrict the deploy public key in ~/.ssh/authorized_keys with:
command="$HOME/.local/bin/$NAMESPACE-gateway",no-agent-forwarding,no-port-forwarding,no-pty,no-user-rc,no-X11-forwarding ssh-ed25519 <public-key>
EOF
