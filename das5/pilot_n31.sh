#!/usr/bin/env bash
# 2026-12-05 (user): pilots before re-running every n=13 experiment at n=31.
# Starts when rerun_nolog.sh has finished (RERUN_NOLOG_DONE). Seed 0 only.
#  A. attacks at n=31, 5k offered (~45% of f=10 saturation, like 10k at n=13
#     f=3), f=7 (same slack as n=13 f=3) vs f=10 (the bound): silent and
#     equivocate; selective omission p=1.0 at f=10, dispute control off/on.
#     All with the controller's n-f grace (EPOCH_GRACE_MAX_S=30: the old
#     wait-for-all stalled sel31 at epoch 6, "29/31 ready").
#  B. fault-free n=31 f=1 and f=5 spot points, 3 protocols, to set Fig. 2 grids.
# Same scheduler as rerun_nolog.sh: N jobs (> 15 min) start only 20:00-06:30.
# Done list pilot_n31.done; ends with PILOT_N31_DONE.
cd "$(dirname "$0")/.."
export OPTIBRB_COMPACT_COMMITTEES=1 OPTIBRB_NO_BID_LATENCY_LOG=1
DG=$PWD/build_ct/main   # 2026-12-05 19:30: Salticidae conn_timeout fix (was build_diag)
DC=$PWD/build_ct/main   # build_ct also has the selective attack (was build_dc)
DONE=pilot_n31.done; touch $DONE
W800="OPTIBRB_ACK_MS=10 OPTIBRB_CLIENT_WINDOW=800"
N31A="N=31 CPH=8 EPOCHS=25 BOOT=5 TIME=00:12:00 ANALYSIS_MARGIN_MIN=11 MAX_TRIES=3 SAVE_SUMMARY=1 RECOVERY_MS=1000 RATES=5000 EPOCH_GRACE_MAX_S=30 $W800"
N31F="N=31 CPH=8 TIME=00:04:00 ANALYSIS_MARGIN_MIN=11 MAX_TRIES=3 OPTIBRB_BINARY=$DG $W800"
JOBS=()
add() { JOBS+=("$*"); }
for f in 10 7; do for t in silent equivocate; do
  add N pilot31_att PROTOCOLS=optibrb F=$f BYZ_TYPE=$t SEEDS=0 OPTIBRB_BINARY=$DG $N31A; done; done
V10=11,12,13,14,15,16,17,18,19,20
add N pilot31_sel_off PROTOCOLS=optibrb F=10 BYZ_TYPE=selective:1.0 OPTIBRB_VICTIMS=$V10 SEEDS=0 OPTIBRB_BINARY=$DC OPTIBRB_DISPUTE=0 $N31A
add N pilot31_sel_dc2 PROTOCOLS=optibrb F=10 BYZ_TYPE=selective:1.0 OPTIBRB_VICTIMS=$V10 SEEDS=0 OPTIBRB_BINARY=$DC OPTIBRB_DISPUTE=1 $N31A
for spec in 1:20000 1:40000 5:10000 5:20000; do f=${spec%:*}; r=${spec#*:}
  for pr in optibrb bonomi bracha; do
    add A pilot31_ff PROTOCOLS=$pr F=$f RATES=$r SEEDS=0 $N31F; done; done

night_start_ok() { local h=$((10#$(date +%H))) m=$((10#$(date +%M)))
  (( h >= 20 || h < 6 || (h == 6 && m < 30) )); }
is_done() { grep -qxF -- "$1" $DONE; }
run() {
  set -- $1; local tag=$2; shift 2
  echo "===== JOB $tag $* ($(date "+%F %T"))"
  env MAX_TRIES=2 N=13 NET=eth RPH=1 CPH=1 "$@" TAG=$tag bash das5/sweep_scale.sh
  learning/.env/bin/python3 das5/compact_committees.py das5_runs >> compact_committees.log 2>&1 || true
}
echo "[pilot] waiting for RERUN_NOLOG_DONE ($(date "+%F %T"))"
until grep -q RERUN_NOLOG_DONE rerun_nolog.log; do sleep 120; done
echo "[sched] ${#JOBS[@]} jobs ($(date "+%F %T"))"
while :; do
  next=""; pending=0
  for j in "${JOBS[@]}"; do is_done "$j" && continue; pending=1
    if [[ $j == A* ]] || night_start_ok; then next=$j; break; fi; done
  if [[ -z $next ]]; then
    (( pending )) || break
    sleep 300; continue
  fi
  run "$next"
  echo "$next" >> $DONE
done
echo PILOT_N31_DONE
