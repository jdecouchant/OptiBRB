#!/usr/bin/env bash
# Phase 1 (2026-11-30): large-n smoke tests, then packing/network calibration at n=13.
cd "$(dirname "$0")/.."
set -x
N=61 F=20 RATES="1000" PROTOCOLS="optibrb bracha" TAG=smoke_n61 TIME=00:04:00 KEEP_LOGS=1 bash das5/sweep_scale.sh
N=31 F=10 RATES="2000" PROTOCOLS="optibrb bracha" TAG=smoke_n31 TIME=00:04:00 bash das5/sweep_scale.sh
for cfg in "eth 1 1" "ib 1 1" "ib 3 8"; do
  set -- $cfg
  N=13 F=4 NET=$1 RPH=$2 CPH=$3 RATES="10000 20000 30000" PROTOCOLS="optibrb bracha" \
    TAG=calib_n13_$1_r$2c$3 TIME=00:03:00 bash das5/sweep_scale.sh
done
echo PHASE1_DONE
