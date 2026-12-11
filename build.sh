#!/usr/bin/env bash
# Build all MarketScale programs into bin/ (Linux, macOS with GCC, MSYS2 on Windows).
set -euo pipefail
cd "$(dirname "$0")"
make -j4 all
[ -f ../CCP_Part1_233532_233586_233606/CS426_New_Project_Prototype/marketscale_seq.cpp ] && make prototype || true
ls -l bin
