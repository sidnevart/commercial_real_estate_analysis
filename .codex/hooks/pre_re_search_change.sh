#!/usr/bin/env bash
set -euo pipefail

cat <<'EOF'
[codex-hook] realty-search pre-change checklist
- confirm exact failing address/segment/area/deal_type
- decide whether issue is address parsing, Tier-1 gating, stale data, or radius/locality policy
- add or update regression coverage before large edits
EOF
