#!/usr/bin/env bash
# Weak-scaling inputs: ~10M rows per node (1M orders each) -> 1, 2, 3 node datasets.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p data
for n in 1 2 3; do
  [ -f data/w${n}.csv ] || python3 scripts/generate_sample_dataset.py --output data/w${n}.csv --orders ${n}000000 --seed 42
done
