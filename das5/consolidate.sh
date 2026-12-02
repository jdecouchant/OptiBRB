#!/usr/bin/env bash
# 2026-12-02: consolidate the evaluation of the submitted paper, 3 seeds
# everywhere, all on one binary (build_fc; flow control OFF unless a block says
# otherwise, which is the open-loop setup the paper describes). Starts after
# flow_equiv.sh.
#   F2  fault-free, each protocol at its Fig. 2 peak rate, flow control off vs
#       W=800 (does the window cost peak throughput?)  -> cons_ff_off, cons_ff_w800
#   F1  equivocate f=3 10k W=800 for Bracha and B-BRB  -> cons_flow_equiv_w800
#       (OptiBRB seeds: flow_equiv_w800)
#   T   Fig. 6 timeline: silent f=3 10k rt100, 3 protocols -> cons_timeline_f3
#   S   static f=3: silent, slow:300 at 10k; equivocate at 5k -> cons_static_f3
#   R   reporting attack f=3 10k                       -> cons_reporting_f3
#   A   adaptive f=3 (switch at epoch 10): silent, slow:300 at 10k; equivocate
#       at 5k                                          -> cons_adaptive_f3
# DAS5 rule: jobs longer than 15 min only 20:00-07:00. F2 and A jobs fit in
# 15 min and run any time; F1/T/S/R are night-only. F2 runs until 20:00, the
# night blocks then run, and F2 resumes afterwards (finished runs are skipped).
cd "$(dirname "$0")/.."
export OPTIBRB_BINARY=$PWD/build_fc/main OPTIBRB_COMPACT_COMMITTEES=1
SEEDS3="0 42 123"
until grep -q FLOW_EQUIV_DONE flow_equiv.log; do sleep 60; done
block() { echo "===== BLOCK $* ($(date "+%F %T"))"; }
is_day() { local h=$((10#$(date +%H))); (( h >= 7 && h < 20 )); }
night_only() { while is_day; do sleep 300; done; }
p() { local tag=$1; shift
      env "$@" MAX_TRIES=2 N=13 NET=eth RPH=1 CPH=1 TAG=$tag bash das5/sweep_scale.sh; }

F2_CONFIGS="optibrb:1:35000 bonomi:1:40000 bracha:1:20000
            optibrb:2:35000 bonomi:2:30000 bracha:2:20000
            optibrb:4:20000 bonomi:4:20000 bracha:4:20000"
f2() {  # f2 <stop_at_night 0|1>
  local seed c pr f r
  for seed in $SEEDS3; do for c in $F2_CONFIGS; do
    IFS=: read -r pr f r <<< "$c"
    [[ $1 == 1 ]] && ! is_day && return 0
    p cons_ff_off  PROTOCOLS=$pr F=$f RATES=$r SEEDS=$seed TIME=00:03:00 ANALYSIS_MARGIN_MIN=8
    [[ $1 == 1 ]] && ! is_day && return 0
    p cons_ff_w800 PROTOCOLS=$pr F=$f RATES=$r SEEDS=$seed TIME=00:03:00 ANALYSIS_MARGIN_MIN=8 \
      OPTIBRB_ACK_MS=10 OPTIBRB_CLIENT_WINDOW=800
  done; done
}
ATT="F=3 EPOCHS=30 BOOT=5 TIME=00:12:00 SAVE_SUMMARY=1"

block "F2 fault-free peak, off vs W=800 (daytime part)"; f2 1

night_only
block "F1 equivocate f=3 10k W=800, Bracha + B-BRB"
p cons_flow_equiv_w800 $ATT PROTOCOLS="bracha bonomi" BYZ_TYPE=equivocate RECOVERY_MS=1000 \
  RATES=10000 SEEDS="$SEEDS3" OPTIBRB_ACK_MS=10 OPTIBRB_CLIENT_WINDOW=800
night_only
block "T Fig. 6 timeline, silent rt100 10k"
p cons_timeline_f3 $ATT PROTOCOLS="optibrb bracha bonomi" BYZ_TYPE=silent RECOVERY_MS=100 \
  RATES=10000 SEEDS="$SEEDS3"
block "S static f=3"
for t in silent slow:300; do night_only
  p cons_static_f3 $ATT PROTOCOLS=optibrb BYZ_TYPE=$t RECOVERY_MS=1000 RATES=10000 SEEDS="$SEEDS3"
done
night_only
p cons_static_f3 $ATT PROTOCOLS=optibrb BYZ_TYPE=equivocate RECOVERY_MS=1000 RATES=5000 SEEDS="$SEEDS3"
night_only
block "R reporting f=3 10k"
p cons_reporting_f3 $ATT PROTOCOLS=optibrb BYZ_TYPE=none REPORTING=1 RECOVERY_MS=1000 \
  RATES=10000 SEEDS="$SEEDS3"
block "A adaptive f=3"
for spec in "10000 silent" "10000 slow:300" "5000 equivocate"; do
  set -- $spec
  p cons_adaptive_f3 PROTOCOLS=optibrb F=3 BYZ_TYPE=none SWITCH_EPOCH=10 SWITCHED_TYPE=$2 \
    EPOCHS=40 RECOVERY_MS=1000 BOOT=5 TIME=00:07:00 ANALYSIS_MARGIN_MIN=8 SAVE_SUMMARY=1 \
    RATES=$1 SEEDS="$SEEDS3"
done
block "F2 fault-free peak (rest)"; f2 0
echo CONSOLIDATE_DONE
