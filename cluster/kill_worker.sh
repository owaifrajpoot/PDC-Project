#!/usr/bin/env bash
# Crash-stop the worker on a PC (fault-tolerance demo). Run from PC1:
#   cluster/kill_worker.sh 192.168.1.102          # SIGKILL over ssh (process crash)
#   cluster/kill_worker.sh 192.168.1.102 STOP     # SIGSTOP = frozen machine, detected by heartbeat timeout
# On the PC itself you can also just press Ctrl+C, or pull its network cable.
set -euo pipefail
cd "$(dirname "$0")/.."
source cluster/cluster.conf
HOST=$1; SIG=${2:-KILL}
ssh "$SSH_USER@$HOST" "pkill -$SIG -f marketscale_worker" && echo "sent SIG$SIG to worker on $HOST"
