#!/usr/bin/env bash
# Run on PC1. Starts the coordinator and waits for NODES workers (default 3).
#   cluster/run_coordinator.sh [NODES] [extra coordinator args...]
set -euo pipefail
cd "$(dirname "$0")/.."
source cluster/cluster.conf
NODES=${1:-3}; shift || true
mkdir -p results/runs ckpt
STAMP=$(date +%Y%m%d_%H%M%S)
exec bin/marketscale_coord --input "$DATA" --support "$SUPPORT" --conf "$CONF" --port "$COORD_PORT" \
  --chunks "$CHUNKS" --min-workers "$NODES" --max-workers "$NODES" --hb-timeout "$HB_TIMEOUT" \
  --out "results/runs/${STAMP}_dist" --stats "results/runs/${STAMP}_stats.json" \
  --events "results/runs/${STAMP}_events.csv" --checkpoint ckpt "$@"
