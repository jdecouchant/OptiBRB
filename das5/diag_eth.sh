#!/usr/bin/env bash
# Is the n=61 latency blow-up caused by IPoIB tx drops? Same runs on 1 GbE (2026-11-30).
cd "$(dirname "$0")/.."
export CPU_SAMPLE=1
N=61 F=20 NET=eth RATES="1000" PROTOCOLS="optibrb bracha" TAG=diag_n61_eth TIME=00:04:00 KEEP_LOGS=1 bash das5/sweep_scale.sh
echo DIAGETH_DONE
