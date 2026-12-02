#!/usr/bin/env bash
# 2026-12-01: equivocation collapses at 10k/s (also in bitmap mode). Run the
# equivocation attacks also at 5k/s so the paper can use either rate.
# Starts once attacks_v3.sh has finished its f=3 block (or stops if its verify failed).
cd "$(dirname "$0")/.."
V3=$PWD/build_v3/main
export OPTIBRB_COMPACT_COMMITTEES=1
night_only() { while h=$((10#$(date +%H))); (( h >= 7 && h < 20 )); do sleep 300; done; }
block() { echo "===== BLOCK $* ($(date "+%F %T"))"; }
until grep -qE "BLOCK A4|VERIFY FAILED" attacks_v3.log; do sleep 300; done
grep -q "VERIFY FAILED" attacks_v3.log && { echo "verify failed, not running"; exit 1; }
p() { local tag=$1; shift; night_only
      env "$@" OPTIBRB_BINARY=$V3 MAX_TRIES=2 N=13 NET=eth RPH=1 CPH=1 RATES=5000 SEEDS=0 \
          PROTOCOLS=optibrb TAG=$tag bash das5/sweep_scale.sh; }
block "equivocation at 5k/s"
p paper_static_f3_5k   F=3 BYZ_TYPE=equivocate EPOCHS=30 RECOVERY_MS=1000 BOOT=5 TIME=00:12:00 SAVE_SUMMARY=1
p paper_adaptive_f3_5k F=3 BYZ_TYPE=none SWITCH_EPOCH=10 SWITCHED_TYPE=equivocate EPOCHS=40 RECOVERY_MS=1000 BOOT=5 TIME=00:15:00 SAVE_SUMMARY=1
p attacks_n13_f4_rt100_5k F=4 BYZ_TYPE=equivocate EPOCHS=30 RECOVERY_MS=100 BOOT=5 TIME=00:20:00 SAVE_SUMMARY=1
echo EQUIV5K_DONE
