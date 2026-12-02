#!/usr/bin/env bash
# n=31 on 1 GbE, packed 3/8 (2026-11-30). No blacklisting retries: report unhealthy and stop.
cd "$(dirname "$0")/.."
export CPU_SAMPLE=1 MAX_TRIES=1
N=31 F=10 NET=eth RATES="2000" PROTOCOLS="optibrb bracha" TAG=diag_n31_eth TIME=00:04:00 bash das5/sweep_scale.sh
echo N31ETH_DONE
