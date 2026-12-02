#!/bin/bash
# Re-run the 1024 B / 16 KB payload points with max_msg_size raised
# (branch fix-max-msg-size). Same settings as master_ff.sh block A1.
cd "$(dirname "$0")/.."
export DEPS_PREFIX=/var/scratch/jdecouch/optibrb_deps
for b in 1024 16384; do
  OPTIBRB_BINARY=$PWD/build_mm$b/main MAX_TRIES=2 N=13 F=4 NET=eth RPH=1 CPH=1 RATES="200" \
    PROTOCOLS="optibrb bracha bonomi" SEEDS="0" TAG=payload_fix_n13_f4_${b}B TIME=00:02:00 \
    bash das5/sweep_scale.sh
done
echo FIX_PAYLOAD_DONE
