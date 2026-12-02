#!/usr/bin/env bash
# Attack reruns with build_v3 (2026-12-01). In compact mode, build_v2 runs
# collapsed over time: pool lookups re-scanned the growing pool files on the
# event loop and dropped committees of epochs not yet visible. build_v3 tails
# the pool files incrementally, keeps all epochs, and clients wait 1 s before
# adopting a new pool. Bracha/B-BRB timeline runs (paper_timeline_f3) are
# unaffected and kept.
#
# 1. daytime check (15-min jobs): f=3 silent rt100 must reach the offered load,
#    otherwise stop; 2. P1 f=3 paper attacks; 3. A4 f=4 attacks. 2 and 3 only
#    start between 20:00 and 07:00 (DAS5 daytime rule).
cd "$(dirname "$0")/.."
V3=$PWD/build_v3/main
export OPTIBRB_COMPACT_COMMITTEES=1

night_only() {  # wait until 20:00-07:00
    while h=$((10#$(date +%H))); (( h >= 7 && h < 20 )); do sleep 300; done
}
block() { echo "===== BLOCK $* ($(date '+%F %T'))"; }

# ---- 1. verification ----------------------------------------------------------
block "VERIFY build_v3"
for spec in "silent 100" "equivocate 1000"; do
    set -- $spec
    OPTIBRB_BINARY=$V3 MAX_TRIES=2 ANALYSIS_MARGIN_MIN=9 N=13 F=3 NET=eth RPH=1 CPH=1 RATES=10000 \
        SEEDS=0 PROTOCOLS=optibrb TAG=verify_v3 TIME=00:06:00 SAVE_SUMMARY=1 EPOCHS=30 BOOT=5 \
        BYZ_TYPE=$1 RECOVERY_MS=$2 bash das5/sweep_scale.sh
done
thr=$(grep -h -m1 THROUGHPUT das5_runs/verify_v3/optibrb_10000_13_3_silent_seed_0/analysis/slurm_*.out 2>/dev/null | awk '{print int($2)}')
echo "verify: silent rt100 throughput=${thr:-none}"
if (( ${thr:-0} < 9500 )); then echo "VERIFY FAILED: not rerunning attacks"; exit 1; fi

# ---- 2. P1: paper attack figures (f=3, n=13, 10k msg/s) -------------------------
block "P1 attacks f=3 (Fig. 5, adaptive, reporting, Fig. 6)"
night_only
p1() {  # p1 <tag> <extra env...>
    local tag=$1; shift
    env "$@" OPTIBRB_BINARY=$V3 MAX_TRIES=2 N=13 F=3 NET=eth RPH=1 CPH=1 RATES="10000" \
        SEEDS="0" TAG=$tag bash das5/sweep_scale.sh
}
p1 paper_timeline_f3 BYZ_TYPE=silent EPOCHS=30 RECOVERY_MS=100 BOOT=5 SAVE_SUMMARY=1 \
    TIME=00:12:00 PROTOCOLS=optibrb                            # Fig. 6
for t in silent equivocate slow:300; do                       # Fig. 5 (static)
    p1 paper_static_f3 BYZ_TYPE=$t EPOCHS=30 RECOVERY_MS=1000 BOOT=5 TIME=00:12:00 PROTOCOLS=optibrb
done
for t in silent equivocate slow:300; do                       # adaptive (text)
    p1 paper_adaptive_f3 BYZ_TYPE=none SWITCH_EPOCH=10 SWITCHED_TYPE=$t EPOCHS=40 \
        RECOVERY_MS=1000 BOOT=5 TIME=00:15:00 PROTOCOLS=optibrb
done
p1 paper_reporting_f3 BYZ_TYPE=none REPORTING=1 EPOCHS=30 RECOVERY_MS=1000 BOOT=5 \
    TIME=00:12:00 PROTOCOLS=optibrb                            # reporting (text)

# ---- 3. A4: f=4 attacks (Reviewer B) --------------------------------------------
block "A4 attacks f=4"
a4() {  # a4 <type> <recovery_ms>
  local t=$1 bt=$1 rep=0
  [[ $t == reporting ]] && { bt=none; rep=1; }
  night_only
  OPTIBRB_BINARY=$V3 MAX_TRIES=2 BYZ_TYPE=$bt REPORTING=$rep EPOCHS=30 RECOVERY_MS=$2 BOOT=5 \
    N=13 F=4 NET=eth RPH=1 CPH=1 RATES="10000" PROTOCOLS="optibrb" SEEDS="0" \
    TAG=attacks_n13_f4_rt$2 TIME=00:20:00 bash das5/sweep_scale.sh
}
for t in silent slow:300 equivocate reporting pdelay:0.05:300 pdelay:0.2:300 pdelay:0.5:300 pomit:0.05 pomit:0.2; do
  a4 "$t" 100
done
for t in pdelay:0.05:300 pdelay:0.2:300 pdelay:0.5:300; do
  a4 "$t" 1000
done

block "ATTACKS DONE"
echo ATTACKSV3_DONE
