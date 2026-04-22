#!/usr/bin/env bash
set -euo pipefail

cat <<'EOF'
[codex-hook] realty-search post-fix checklist
- replay exact failing address
- inspect journalctl for Tier-1/Tier-2/radius/final validation stages
- if stale data was involved, record IDs or add regression case
EOF
