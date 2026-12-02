#!/usr/bin/env bash
# Rerun after quota incident (2026-11-30): n=61 eth with blacklist, then rest of calibration.
cd "$(dirname "$0")/.."
set -x
export CPU_SAMPLE=1
N=61 F=20 NET=eth RATES="1000" PROTOCOLS="optibrb" TAG=diag_n61_eth_bl TIME=00:04:00 bash das5/sweep_scale.sh
unset CPU_SAMPLE
for cfg in "ib 1 1" "ib 3 8"; do
  set -- $cfg
  N=13 F=4 NET=$1 RPH=$2 CPH=$3 RATES="10000 20000 30000" PROTOCOLS="optibrb bracha" \
    TAG=calib_n13_$1_r$2c$3 TIME=00:03:00 bash das5/sweep_scale.sh
done
echo PHASE1B_DONE
