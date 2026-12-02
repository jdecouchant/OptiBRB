#!/usr/bin/env bash
# Diagnose OptiBRB latency blow-up at n=61 (2026-11-30): rate ladder + per-thread CPU.
cd "$(dirname "$0")/.."
export CPU_SAMPLE=1
N=61 F=20 RATES="500 2000" PROTOCOLS="optibrb" TAG=diag_n61 TIME=00:04:00 KEEP_LOGS=1 bash das5/sweep_scale.sh
N=61 F=20 RATES="1000" PROTOCOLS="optibrb bracha" TAG=diag_n61 TIME=00:04:00 KEEP_LOGS=1 bash das5/sweep_scale.sh
echo DIAG_DONE
