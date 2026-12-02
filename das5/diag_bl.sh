#!/usr/bin/env bash
# n=61 on 1 GbE with unhealthy hosts blacklisted up front (2026-11-30).
cd "$(dirname "$0")/.."
until grep -q DIAGRC4_DONE diag_rc4.log; do sleep 15; done
export CPU_SAMPLE=1
N=61 F=20 NET=eth RATES="1000" PROTOCOLS="optibrb" TAG=diag_n61_eth_bl TIME=00:04:00 KEEP_LOGS=1 bash das5/sweep_scale.sh
echo DIAGBL_DONE
