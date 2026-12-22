#!/usr/bin/env bash
# The final check uses only a disposable Compose project (see the Python guard).
set -euo pipefail
: "${1:?Usage: stage4-acceptance.sh EVIDENCE_DIR}"
exec python3 "$(dirname "$0")/stage4-acceptance.py" "$1"
