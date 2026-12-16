#!/usr/bin/env bash
set -euo pipefail

# Publish an initial batch of events to Kafka for local testing.
# Usage: ./scripts/seed.sh [count]

COUNT="${1:-200}"
INTERVAL="${2:-0.05}"

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

if [ -d ".venv" ]; then
  PY=".venv/bin/python"
else
  PY="python3"
fi

echo "[seed] publishing ${COUNT} events to topic market_ticks..."
"$PY" -m src.generator.producer --seed "$COUNT" --interval "$INTERVAL"
echo "[seed] complete."
