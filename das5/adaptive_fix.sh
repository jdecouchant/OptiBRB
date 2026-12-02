#!/usr/bin/env bash
# 2026-12-02: rerun the adaptive attacks after fixing das5/net_sample.sh.
# Bug: the controller's SIGUSR1 (adaptive switch) went to the net_sample.sh
# bash wrapper, which had no handler and died, ending the srun step and
# killing the attacker replicas at the switch epoch; the controller then
# waited forever for their epoch-11 observations (no new committees).
# Daytime-sized: 7 min runs + 8 min analysis margin = 15 min jobs.
cd "$(dirname "$0")/.."
V3=$PWD/build_v3/main
export OPTIBRB_COMPACT_COMMITTEES=1
block() { echo "===== BLOCK $* ($(date '+%F %T'))"; }
run() {  # run <tag> <rate> <type>
  block "$1 $2 $3"
  OPTIBRB_BINARY=$V3 MAX_TRIES=2 ANALYSIS_MARGIN_MIN=8 N=13 F=3 NET=eth RPH=1 CPH=1 RATES=$2 \
    SEEDS=0 PROTOCOLS=optibrb TAG=$1 TIME=00:07:00 SAVE_SUMMARY=1 \
    BYZ_TYPE=none SWITCH_EPOCH=10 SWITCHED_TYPE=$3 EPOCHS=40 RECOVERY_MS=1000 BOOT=5 \
    bash das5/sweep_scale.sh
}
run paper_adaptive_f3_fix 5000  equivocate
run paper_adaptive_f3_fix 10000 silent
run paper_adaptive_f3_fix 10000 slow:300
run paper_adaptive_f3_fix 10000 equivocate
block "ADAPTIVE FIX DONE"
