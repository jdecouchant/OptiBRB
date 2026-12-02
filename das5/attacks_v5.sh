#!/usr/bin/env bash
# build_v5 (2026-12-01): conflict-triggered recovery (OPTIBRB_CONFLICT_RECOVERY=1).
# A replica that sees two different contents for the same undelivered bid
# enters recovery immediately instead of waiting for the recovery timeout.
# Replays the equivocation experiments with v5. Same parameters as the
# attacks_v3 runs; tags carry a _v5 suffix. Night window only (jobs > 15 min).
cd "$(dirname "$0")/.."
V5=$PWD/build_v5/main
export OPTIBRB_COMPACT_COMMITTEES=1 OPTIBRB_CONFLICT_RECOVERY=1
night_only() { while h=$((10#$(date +%H))); (( h >= 7 && h < 20 )); do sleep 300; done; }
block() { echo "===== BLOCK $* ($(date '+%F %T'))"; }
run() {  # run <tag> <env...>
  local tag=$1; shift; night_only
  env "$@" OPTIBRB_BINARY=$V5 MAX_TRIES=2 N=13 NET=eth RPH=1 CPH=1 RATES=10000 \
      PROTOCOLS=optibrb TAG=$tag bash das5/sweep_scale.sh
}
block "v5 static equivocate f=3 seed 0 (Fig. 5)"
run paper_static_f3_v5 F=3 SEEDS=0 BYZ_TYPE=equivocate EPOCHS=30 RECOVERY_MS=1000 BOOT=5 TIME=00:12:00 SAVE_SUMMARY=1
block "v5 fault-free sanity f=1 30k"
OPTIBRB_BINARY=$V5 MAX_TRIES=2 N=13 F=1 NET=eth RPH=1 CPH=1 RATES=30000 PROTOCOLS=optibrb \
  SEEDS=0 TAG=test_v5_ff TIME=00:03:00 bash das5/sweep_scale.sh
block "v5 adaptive equivocate f=3"
run paper_adaptive_f3_v5 F=3 SEEDS=0 BYZ_TYPE=none SWITCH_EPOCH=10 SWITCHED_TYPE=equivocate EPOCHS=40 RECOVERY_MS=1000 BOOT=5 TIME=00:15:00 SAVE_SUMMARY=1
block "v5 equivocate f=4 rt100"
run attacks_n13_f4_rt100_v5 F=4 SEEDS=0 BYZ_TYPE=equivocate EPOCHS=30 RECOVERY_MS=100 BOOT=5 TIME=00:20:00 SAVE_SUMMARY=1
block "v5 static equivocate f=3 seeds 42 123 (robustness)"
run paper_static_f3_v5 F=3 SEEDS="42 123" BYZ_TYPE=equivocate EPOCHS=30 RECOVERY_MS=1000 BOOT=5 TIME=00:12:00 SAVE_SUMMARY=1
block "V5 DONE"
