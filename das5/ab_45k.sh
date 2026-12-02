#!/usr/bin/env bash
# A/B (2026-11-30): why does OptiBRB f=1 saturate at ~29k tonight vs ~48k in the paper?
#  head     = pristine repo HEAD 28a6212 (bitmaps, MSG_LOAD off)
#  bitmaps  = today build_compact, compact off
#  compact  = today build_compact, compact on
cd "$(dirname "$0")/.."
run() {  # run <tag> <binary> <compact>
  OPTIBRB_BINARY=$2 OPTIBRB_COMPACT_COMMITTEES=$3 MAX_TRIES=2 N=13 F=1 NET=eth RPH=1 CPH=1 \
    RATES="45000" PROTOCOLS="optibrb" SEEDS="0" TAG=ab45k_$1 TIME=00:03:00 bash das5/sweep_scale.sh
}
run head    /var/scratch/jdecouch/OptiBRB_head/build_head/main 0
run bitmaps $PWD/build_compact/main 0
run compact $PWD/build_compact/main 1
echo AB_DONE
