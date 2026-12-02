#!/usr/bin/env bash
# Table II, same day (2026-11-30): bytes per broadcast at n=13, 10k msg/s, dedicated
# 1 GbE nodes, 4 B and 256 B payloads, f=1 and f=4, all three protocols.
# OptiBRB uses compact committee references. (OptiBRB 256 B f=1/f=4 already in
# das5_runs/table2_256B_cc1.)
cd "$(dirname "$0")/.."
export OPTIBRB_COMPACT_COMMITTEES=1 MAX_TRIES=2
for f in 1 4; do
  OPTIBRB_BINARY=$PWD/build_compact256/main N=13 F=$f NET=eth RPH=1 CPH=1 RATES="10000" \
    PROTOCOLS="bracha bonomi" TAG=table2_256B_cc1 TIME=00:05:00 bash das5/sweep_scale.sh
  OPTIBRB_BINARY=$PWD/build_compact/main N=13 F=$f NET=eth RPH=1 CPH=1 RATES="10000" \
    PROTOCOLS="optibrb bracha bonomi" TAG=table2_4B_cc1 TIME=00:05:00 bash das5/sweep_scale.sh
done
echo TABLE2BOTH_DONE
