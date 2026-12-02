#!/usr/bin/env bash
# build_v4 tests (2026-12-01, daytime 15-min jobs): processing-clock recovery
# timers (OPTIBRB_LAG_TIMER=1). Each run writes per-replica lag CSVs
# (wall_ms,lag_ms,pending_timers,timeouts_fired,recoveries_entered,delivered)
# to das5_runs/test_v4/lag/<name>/.
cd "$(dirname "$0")/.."
V4=$PWD/build_v4/main
export OPTIBRB_COMPACT_COMMITTEES=1
block() { echo "===== BLOCK $* ($(date "+%F %T"))"; }
run() {  # run <name> <lag_timer 0|1> <env...>
    local name=$1 lt=$2; shift 2
    local lagdir=$PWD/das5_runs/test_v4/lag/$name; mkdir -p "$lagdir"
    block "$name"
    env "$@" OPTIBRB_LAG_TIMER=$lt OPTIBRB_LAG_LOG_DIR=$lagdir OPTIBRB_BINARY=$V4 MAX_TRIES=2 \
        ANALYSIS_MARGIN_MIN=9 N=13 NET=eth RPH=1 CPH=1 SEEDS=0 PROTOCOLS=optibrb \
        TAG=test_v4_$name TIME=00:06:00 SAVE_SUMMARY=1 EPOCHS=30 BOOT=5 bash das5/sweep_scale.sh
}
run equiv10k_lag  1 F=3 RATES=10000 BYZ_TYPE=equivocate RECOVERY_MS=1000
run equiv10k_base 0 F=3 RATES=10000 BYZ_TYPE=equivocate RECOVERY_MS=1000
run silent10k_lag 1 F=3 RATES=10000 BYZ_TYPE=silent RECOVERY_MS=100
run ff30k_lag     1 F=1 RATES=30000 BYZ_TYPE=none RECOVERY_MS=1000
echo TEST_V4_DONE
