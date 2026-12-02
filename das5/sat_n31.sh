#!/usr/bin/env bash
# n=31 f=10 saturation sweep, 1 GbE, one replica per node, 8 clients per node (2026-11-30).
cd "$(dirname "$0")/.."
export MAX_TRIES=3
N=31 F=10 NET=eth RPH=1 CPH=8 RATES="2000 4000 6000 8000 10000 12000" PROTOCOLS="optibrb bracha" \
  SEEDS="0" TAG=sat_n31_eth TIME=00:04:00 bash das5/sweep_scale.sh
echo SATN31_DONE
