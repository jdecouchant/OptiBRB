#!/usr/bin/env bash
# 2026-12-05 (user): n=31 versions of the n=13 experiments, as ADDITIONAL
# experiments: starts only after pilot_n31.sh (PILOT_N31_DONE), which itself
# waits for the n=13 queue (rerun_nolog.sh), so nothing here competes with n=13.
# Fixed part (A jobs, <= 15 min):
#   - Figs. 2/3 at n=31 with build_ct (Salticidae conn_timeout fix), tag nlw_n31ct:
#     f=10 4k-12k (+ OptiBRB 14k/16k) re-measured (nlw_sat_n31 had the 180 s
#     reconnection stall), f=1 10k-60k, f=5 5k-30k; 3 protocols, seeds 0/42/123.
#   - Table II at n=31: f=1 and f=10, 4 B / 256 B, 4k msg/s (all keep up),
#     build_ct / build_ct256 (conn_timeout fix), no acks like n=13 (tags table2_{4B,256B}_n31).
# Extra jobs (attacks, Phase 2): one job per line in das5/n31_extra_jobs.txt,
# "<N|A> <tag> <env...>", re-read every pass and placed FIRST in the order.
# N jobs (> 15 min) start only 20:00-06:30. Done list n31_queue.done; ends N31_QUEUE_DONE.
cd "$(dirname "$0")/.."
export OPTIBRB_COMPACT_COMMITTEES=1 OPTIBRB_NO_BID_LATENCY_LOG=1
DG=$PWD/build_ct/main   # Salticidae conn_timeout fix (2026-12-05): no 180 s reconnection stall
C4=$PWD/build_ct/main       # 4 B payload, conn_timeout fix (n=13 Table II: build_compact)
C256=$PWD/build_ct256/main  # 256 B payload, conn_timeout fix (n=13: build_compact256)
DONE=n31_queue.done; touch $DONE
EXTRA=das5/n31_extra_jobs.txt
W800="OPTIBRB_ACK_MS=10 OPTIBRB_CLIENT_WINDOW=800"
N31="N=31 CPH=8 TIME=00:04:00 ANALYSIS_MARGIN_MIN=11 MAX_TRIES=3 OPTIBRB_BINARY=$DG $W800"
T2="N=31 CPH=8 RATES=4000 TIME=00:05:00 ANALYSIS_MARGIN_MIN=11 MAX_TRIES=3 OPTIBRB_NO_BID_LATENCY_LOG=0"
JOBS=()
add() { JOBS+=("$*"); }
grid() {  # grid <seed>
  local s=$1 r pr
  for r in 4000 6000 8000 10000 12000; do for pr in optibrb bonomi bracha; do
    add A nlw_n31ct PROTOCOLS=$pr F=10 RATES=$r SEEDS=$s $N31; done; done
  for r in 14000 16000; do add A nlw_n31ct PROTOCOLS=optibrb F=10 RATES=$r SEEDS=$s $N31; done
  for r in 10000 20000 30000 40000 50000 60000; do for pr in optibrb bonomi bracha; do
    add A nlw_n31ct PROTOCOLS=$pr F=1 RATES=$r SEEDS=$s $N31; done; done
  for r in 5000 10000 15000 20000 25000 30000; do for pr in optibrb bonomi bracha; do
    add A nlw_n31ct PROTOCOLS=$pr F=5 RATES=$r SEEDS=$s $N31; done; done
}
table2() {  # table2 <seed>
  local s=$1 f pr
  for f in 1 10; do for pr in optibrb bracha bonomi; do
    add A table2_4B_n31   PROTOCOLS=$pr F=$f SEEDS=$s OPTIBRB_BINARY=$C4 $T2
    add A table2_256B_n31 PROTOCOLS=$pr F=$f SEEDS=$s OPTIBRB_BINARY=$C256 $T2
  done; done
}
grid 0; table2 0
for s in 42 123; do grid $s; table2 $s; done

night_start_ok() { local h=$((10#$(date +%H))) m=$((10#$(date +%M)))
  (( h >= 20 || h < 6 || (h == 6 && m < 30) )); }
is_done() { grep -qxF -- "$1" $DONE; }
run() {
  set -- $1; local tag=$2; shift 2
  echo "===== JOB $tag $* ($(date "+%F %T"))"
  env MAX_TRIES=2 N=13 NET=eth RPH=1 CPH=1 "$@" TAG=$tag bash das5/sweep_scale.sh
  learning/.env/bin/python3 das5/compact_committees.py das5_runs >> compact_committees.log 2>&1 || true
}
echo "[n31] waiting for PILOT_N31_DONE ($(date "+%F %T"))"
until grep -q PILOT_N31_DONE pilot_n31.log; do sleep 120; done
echo "[sched] ${#JOBS[@]} fixed jobs ($(date "+%F %T"))"
while :; do
  ALL=()
  if [[ -f $EXTRA ]]; then
    while IFS= read -r l; do [[ $l =~ ^[NA]\  ]] && ALL+=("$l"); done < $EXTRA
  fi
  ALL+=("${JOBS[@]}")
  next=""; pending=0
  for j in "${ALL[@]}"; do is_done "$j" && continue; pending=1
    if [[ $j == A* ]] || night_start_ok; then next=$j; break; fi; done
  if [[ -z $next ]]; then
    (( pending )) || break
    sleep 300; continue
  fi
  run "$next"
  echo "$next" >> $DONE
done
echo N31_QUEUE_DONE
