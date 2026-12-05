#!/usr/bin/env bash
# 2026-12-02 22:30: re-measure every throughput/latency number of the paper
# without the per-broadcast "[LATENCY] ... bid=" log line, which capped OptiBRB
# at ~30k msg/s at f=1 (diag_f1: 30.6k with it, the full 45k offered without).
# All protocols run without it (OPTIBRB_NO_BID_LATENCY_LOG=1; the analysis
# takes latency from client timestamps). Binary build_diag (branch perf-diag),
# flow control off unless a job says otherwise. 3 seeds everywhere.
# Replaces consolidate2.sh, whose pending runs all used the logging build.
# Table II measures network bytes at 10k (unaffected by logging): its missing
# seeds use the original binaries, like its seed 0.
#
# Scheduler: every job is ONE run, taken in list (priority) order. DAS5 rule:
# jobs longer than 15 min only 20:00-07:00, so N jobs start only 20:00-06:30
# (in the day the next A job runs instead); A jobs (<= 15 min) run any time. Finished runs are skipped (sweep_scale.sh SKIP),
# so the script can be restarted at any time. Done list: rerun_nolog.done.
cd "$(dirname "$0")/.."
export OPTIBRB_COMPACT_COMMITTEES=1 OPTIBRB_NO_BID_LATENCY_LOG=1
DG=$PWD/build_diag/main
C4=$PWD/build_compact/main
C256=$PWD/build_compact256/main
DONE=rerun_nolog.done; touch $DONE
SEEDS3="0 42 123"
ATT="F=3 EPOCHS=30 BOOT=5 TIME=00:12:00 SAVE_SUMMARY=1 RECOVERY_MS=1000 OPTIBRB_BINARY=$DG"
BASE_T="TIME=00:06:00"   # baselines have no epoch controller to end the run
W800="OPTIBRB_ACK_MS=10 OPTIBRB_CLIENT_WINDOW=800"

JOBS=()
add() { JOBS+=("$*"); }   # add <N|A> <tag> <env...>   (no spaces inside values)
# 2026-12-03 (after resubmission): selective omission at n=31, f=10 (reviewer W2),
# attackers 1-10 starve victims 11-20; dispute control off / on (K=5). First in line.
SEL31="N=31 F=10 CPH=8 BOOT=5 EPOCHS=25 TIME=00:10:00 ANALYSIS_MARGIN_MIN=11 MAX_TRIES=3 SAVE_SUMMARY=1 RECOVERY_MS=1000 RATES=8000 OPTIBRB_BINARY=$PWD/build_dc/main $W800 BYZ_TYPE=selective:1.0 OPTIBRB_VICTIMS=11,12,13,14,15,16,17,18,19,20"
for s in 0 42; do
  add N sel31_off PROTOCOLS=optibrb $SEL31 SEEDS=$s OPTIBRB_DISPUTE=0
  add N sel31_dcx PROTOCOLS=optibrb $SEL31 SEEDS=$s OPTIBRB_DISPUTE=1 OPTIBRB_DISPUTE_EXPIRY=5
done
# 23:35 (user): every number in the paper from the best configuration, i.e. no
# per-bid log line AND client flow control (window 800), for all protocols so
# the comparison stays fair. Tags nlw_*. Open-loop runs (nl_*) are kept only
# to document the equivocation collapse.
FIG="TIME=00:02:00 ANALYSIS_MARGIN_MIN=12 OPTIBRB_BINARY=$DG $W800"
N31="N=31 F=10 CPH=8 TIME=00:04:00 ANALYSIS_MARGIN_MIN=11 MAX_TRIES=3 OPTIBRB_BINARY=$DG $W800"
fig2() {  # fig2 <seed>: full grid, 3 protocols
  local s=$1 f r pr rates
  for f in 1 2 4; do
    case $f in 1) rates="70000 60000 50000 40000 30000 20000 10000" ;;
               2) rates="60000 50000 40000 30000 20000 10000" ;;
               4) rates="40000 30000 20000 10000" ;; esac
    for r in $rates; do for pr in optibrb bonomi bracha; do
      add A nlw_fig2 PROTOCOLS=$pr F=$f RATES=$r SEEDS=$s $FIG; done; done; done
}
# ---- before the resubmission (Dec 3 ~13:00 CET), by OptiBRB's gain ----
# P1. Equivocation at 10k with flow control (open loop collapses, see nl_static_f3).
for s in 0 42 123; do
  add N nlw_static_f3 PROTOCOLS=optibrb $ATT BYZ_TYPE=equivocate RATES=10000 SEEDS=$s $W800; done
# P2. Fig. 2/3 seed 0, full grid.
fig2 0
# P3 (reordered 07:30 Dec 3, f=4 first: B-BRB also keeps up with 20k there now,
# so the f=4 margin hinges on the unmeasured 20k-30k range).
for pr in optibrb bonomi bracha; do
  add A nlw_fig2 PROTOCOLS=$pr F=4 RATES=25000 SEEDS=0 $FIG; done
for spec in 4:25000 4:30000 4:20000 2:50000 2:40000 2:30000 1:50000 \
            1:40000 4:40000 2:60000; do
  f=${spec%:*}; r=${spec#*:}
  for s in 42 123; do for pr in optibrb bonomi; do
    add A nlw_fig2 PROTOCOLS=$pr F=$f RATES=$r SEEDS=$s $FIG; done; done; done
# P4. n=31 OptiBRB tail latency.
for r in 12000 10000 8000; do add A nlw_sat_n31 PROTOCOLS=optibrb RATES=$r SEEDS=0 $N31; done
# P5 (2026-12-03 17:45, user): selective omission vs drop probability, 0.0-1.0
# by 0.1, for an appendix. Same setup and binary as selective_dc.sh, so its
# existing points (0.1/0.5/1.0) are reused (SKIP). Order: seed 0 off + dispute
# control (no expiry), then K=5 seed 0, then seeds 42 and 123.
SELP="PROTOCOLS=optibrb F=3 EPOCHS=30 BOOT=5 TIME=00:07:00 ANALYSIS_MARGIN_MIN=8 SAVE_SUMMARY=1 RECOVERY_MS=1000 RATES=10000 OPTIBRB_BINARY=$PWD/build_dc/main $W800 OPTIBRB_VICTIMS=4,5,6"
PROBS="0.0 0.1 0.2 0.3 0.4 0.5 0.6 0.7 0.8 0.9 1.0"
for p in $PROBS; do
  add A sel_f3_off $SELP BYZ_TYPE=selective:$p SEEDS=0 OPTIBRB_DISPUTE=0
  add A sel_f3_dc2 $SELP BYZ_TYPE=selective:$p SEEDS=0 OPTIBRB_DISPUTE=1; done
for p in $PROBS; do
  add A sel_f3_dcx $SELP BYZ_TYPE=selective:$p SEEDS=0 OPTIBRB_DISPUTE=1 OPTIBRB_DISPUTE_EXPIRY=5; done
for s in 42 123; do for p in $PROBS; do
  add A sel_f3_off $SELP BYZ_TYPE=selective:$p SEEDS=$s OPTIBRB_DISPUTE=0
  add A sel_f3_dc2 $SELP BYZ_TYPE=selective:$p SEEDS=$s OPTIBRB_DISPUTE=1; done; done
# ---- after the resubmission: everything else, 3 seeds ----
for s in 0 42 123; do for pr in optibrb bracha bonomi; do
  bt=""; [[ $pr != optibrb ]] && bt=$BASE_T
  add N nlw_timeline_f3 PROTOCOLS=$pr $ATT BYZ_TYPE=silent RECOVERY_MS=100 RATES=10000 SEEDS=$s $bt $W800; done; done
for s in 0 42 123; do for pr in bracha bonomi; do
  add N nlw_static_f3 PROTOCOLS=$pr $ATT BYZ_TYPE=equivocate RATES=10000 SEEDS=$s $BASE_T $W800; done; done
fig2 42
fig2 123
for s in 0 42 123; do for r in 4000 6000 8000 10000 12000; do for pr in optibrb bracha bonomi; do
  add A nlw_sat_n31 PROTOCOLS=$pr RATES=$r SEEDS=$s $N31; done; done; done
for spec in silent:10000 slow:300:10000 equivocate:5000; do
  t=${spec%:*}; r=${spec##*:}
  for s in 0 42 123; do add N nlw_static_f3 PROTOCOLS=optibrb $ATT BYZ_TYPE=$t RATES=$r SEEDS=$s $W800; done; done
for spec in silent:10000 slow:300:10000 equivocate:10000 equivocate:5000; do
  t=${spec%:*}; r=${spec##*:}
  for s in 0 42 123; do
    add A nlw_adaptive_f3 PROTOCOLS=optibrb F=3 BYZ_TYPE=none SWITCH_EPOCH=10 SWITCHED_TYPE=$t \
      EPOCHS=40 RECOVERY_MS=1000 BOOT=5 TIME=00:07:00 ANALYSIS_MARGIN_MIN=8 SAVE_SUMMARY=1 \
      OPTIBRB_BINARY=$DG RATES=$r SEEDS=$s $W800; done; done
for s in 0 42 123; do
  add N nlw_reporting_f3 PROTOCOLS=optibrb $ATT BYZ_TYPE=none REPORTING=1 RATES=10000 SEEDS=$s $W800; done
for pr in 0.1 0.25 0.5 0.75; do for s in 0 42 123; do
  add N nlw_pomit_f3 PROTOCOLS=optibrb $ATT EPOCHS=40 BYZ_TYPE=pomit:$pr RATES=10000 SEEDS=$s $W800; done; done
# Open-loop equivocation, third seed (documents the collapse).
add N nl_static_f3 PROTOCOLS=optibrb $ATT BYZ_TYPE=equivocate RATES=10000 SEEDS=123
# Table II: network bytes at 10k, unaffected by logging; original binaries
# (no acks on the wire) like its seed 0.
for s in 42 123; do for f in 1 4; do for pr in optibrb bracha bonomi; do
  add A table2_4B_cc1   PROTOCOLS=$pr F=$f RATES=10000 SEEDS=$s TIME=00:05:00 ANALYSIS_MARGIN_MIN=8 OPTIBRB_BINARY=$C4 OPTIBRB_NO_BID_LATENCY_LOG=0
  add A table2_256B_cc1 PROTOCOLS=$pr F=$f RATES=10000 SEEDS=$s TIME=00:05:00 ANALYSIS_MARGIN_MIN=8 OPTIBRB_BINARY=$C256 OPTIBRB_NO_BID_LATENCY_LOG=0
done; done; done

night_start_ok() { local h=$((10#$(date +%H))) m=$((10#$(date +%M)))
  (( h >= 20 || h < 6 || (h == 6 && m < 30) )); }
is_done() { grep -qxF -- "$1" $DONE; }
run() {  # run <job line>
  set -- $1; local tag=$2; shift 2
  echo "===== JOB $tag $* ($(date "+%F %T"))"
  env MAX_TRIES=2 N=13 NET=eth RPH=1 CPH=1 "$@" TAG=$tag bash das5/sweep_scale.sh
}
echo "[sched] ${#JOBS[@]} jobs"
while :; do
  next=""; pending=0
  for j in "${JOBS[@]}"; do is_done "$j" && continue; pending=1
    if [[ $j == A* ]] || night_start_ok; then next=$j; break; fi; done
  if [[ -z $next ]]; then
    (( pending )) || break
    sleep 300; continue          # only night jobs left and it is daytime
  fi
  run "$next"
  echo "$next" >> $DONE
done
echo RERUN_NOLOG_DONE
