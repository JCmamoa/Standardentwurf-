#!/usr/bin/env bash
set -euo pipefail

# Start the local Redpanda stack and print the next commands.
# Run the producer and Spark job in separate terminals for real-time processing.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

echo "[run_local] starting Redpanda + Console..."
docker compose up -d

echo ""
echo "Services:"
echo "  - Redpanda Kafka (external): localhost:19092"
echo "  - Redpanda Console:         http://localhost:8080"
echo "  - Admin API:                http://localhost:9644"
echo ""
echo "Next steps (in separate terminals):"
echo "  1) python -m src.streaming.stream_job                            # consumer/streaming"
echo "  2) python -m src.generator.producer --seed 200 --interval 0.05   # initial load"
echo "  3) python -m src.generator.producer                               # continuous stream"
echo "  4) streamlit run src/dashboard/app.py                             # dashboard"
echo ""
echo "To stop the infrastructure: docker compose down"
