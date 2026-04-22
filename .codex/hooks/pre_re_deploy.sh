#!/usr/bin/env bash
set -euo pipefail

cat <<'EOF'
[codex-hook] realty-search pre-deploy checklist
- run local python3 tests for changed modules
- verify runtime secrets in systemd
- clear only data/offers_cache.db if cold-run is needed
- prepare exact failing address for server smoke
EOF
