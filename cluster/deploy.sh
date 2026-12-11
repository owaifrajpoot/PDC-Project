#!/usr/bin/env bash
# Copy the code (and optionally the dataset) to every PC and build there. Run from PC1.
#   cluster/deploy.sh            # code only
#   cluster/deploy.sh --data     # also copy $DATA (~600 MB for Instacart prior)
set -euo pipefail
cd "$(dirname "$0")/.."
source cluster/cluster.conf
for H in $WORKER_HOSTS; do
  echo "== $H"
  ssh "$SSH_USER@$H" "mkdir -p $REMOTE_DIR/data"
  rsync -az --exclude bin --exclude data --exclude results --exclude ckpt ./ "$SSH_USER@$H:$REMOTE_DIR/"
  [ "${1:-}" = "--data" ] && rsync -az --progress "$DATA" "$SSH_USER@$H:$REMOTE_DIR/$DATA"
  ssh "$SSH_USER@$H" "cd $REMOTE_DIR && bash build.sh >/dev/null && sha256sum $DATA 2>/dev/null | cut -c1-16 || true"
done
echo "All PCs must print the same dataset hash prefix above."
