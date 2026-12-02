#!/usr/bin/env bash
# 2026-12-02: add the 25k msg/s point at f=4 to Fig. 2/3 (gap between 20k and
# 30k), all three protocols, three seeds. Same settings as fig2_compact.sh /
# master_ff.sh P2; daytime-sized (3 min + 12 min margin = 15 min jobs).
cd "$(dirname "$0")/.."
export OPTIBRB_BINARY=$PWD/build_compact/main OPTIBRB_COMPACT_COMMITTEES=1 MAX_TRIES=3
for seed in 0 42 123; do
  N=13 F=4 NET=eth RPH=1 CPH=1 RATES="25000" PROTOCOLS="optibrb bracha bonomi" SEEDS="$seed" \
    TAG=fig2_compact TIME=00:03:00 bash das5/sweep_scale.sh
done
echo FIG2_25K_DONE
