#!/usr/bin/env bash
# Compact committee references vs 6 bitmaps: same binary, flag off/on (2026-11-30).
cd "$(dirname "$0")/.."
export OPTIBRB_BINARY=$PWD/build_compact/main MAX_TRIES=1
for cc in 0 1; do
  OPTIBRB_COMPACT_COMMITTEES=$cc N=13 F=4 NET=eth RPH=3 CPH=8 RATES="5000" PROTOCOLS="optibrb" \
    TAG=compact_smoke_cc$cc TIME=00:03:00 bash das5/sweep_scale.sh
done
echo COMPACT_DONE
