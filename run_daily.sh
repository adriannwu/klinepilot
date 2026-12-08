#!/bin/bash
set -euo pipefail
DIR="$(cd "$(dirname "$0")" && pwd)"
"${PYTHON:-python3}" "$DIR/fetch_kline_signals.py" "$@"
if [[ "${1:-}" != "--seed-initial" ]]; then
  "${PYTHON:-python3}" "$DIR/swing_strategy.py"
fi
