#!/usr/bin/env bash
# n=61 with salticidae recv_chunk_size 4 KB instead of 64 KB (2026-11-30).
cd "$(dirname "$0")/.."
until grep -q DIAGETH_DONE diag_eth.log; do sleep 15; done
export CPU_SAMPLE=1 OPTIBRB_BINARY=$PWD/build_rc4/main
for net in eth ib; do
  N=61 F=20 NET=$net RATES="1000" PROTOCOLS="optibrb" TAG=diag_n61_rc4_$net TIME=00:04:00 KEEP_LOGS=1 bash das5/sweep_scale.sh
done
echo DIAGRC4_DONE
