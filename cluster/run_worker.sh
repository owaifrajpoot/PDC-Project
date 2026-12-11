#!/usr/bin/env bash
# Run on every worker PC (PC1 too). Add --persistent to serve job after job (benchmarks).
#   cluster/run_worker.sh [--persistent] [extra worker args...]
set -euo pipefail
cd "$(dirname "$0")/.."
source cluster/cluster.conf
exec bin/marketscale_worker --coord "$COORD_HOST:$COORD_PORT" --input "$DATA" --threads "$THREADS" \
  --name "$(hostname)" "$@"
