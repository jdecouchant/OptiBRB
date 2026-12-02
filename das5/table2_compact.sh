#!/usr/bin/env bash
# Table II rerun (2026-11-30): n=13, dedicated 1 GbE nodes, 256 B payload, 10k msg/s,
# OptiBRB with compact committee references vs six bitmaps, f=1 and f=4.
cd "$(dirname "$0")/.."
export OPTIBRB_BINARY=$PWD/build_compact256/main MAX_TRIES=1
for f in 1 4; do
  for cc in 1 0; do
    OPTIBRB_COMPACT_COMMITTEES=$cc N=13 F=$f NET=eth RPH=1 CPH=1 RATES="10000" PROTOCOLS="optibrb" \
      TAG=table2_256B_cc$cc TIME=00:05:00 bash das5/sweep_scale.sh
  done
done
# one compact run with raw logs kept, to diagnose latency / lost broadcast
OPTIBRB_BINARY=$PWD/build_compact/main OPTIBRB_COMPACT_COMMITTEES=1 N=13 F=4 NET=eth RPH=3 CPH=8 \
  RATES="5000" PROTOCOLS="optibrb" TAG=compact_diag TIME=00:03:00 KEEP_LOGS=1 bash das5/sweep_scale.sh
echo TABLE2_DONE
