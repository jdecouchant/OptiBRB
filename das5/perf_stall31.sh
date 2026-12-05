#!/bin/bash
# 2026-12-05: profile an OptiBRB replica (node-2) during the n=31 delivery stall
# that starts right after each replica's 16th epoch boundary (680k deliveries;
# t~171 s at 4k msg/s). Same config as diag31_p99_nolog (which reproduced it).
# Trigger: node-2 logs its epoch-15 boundary (t~160 s) -> perf record 35 s
# (covers boundary 16 + stall); gdb all-thread backtraces at +14 s and +17 s.
# Output: perf_stall31/{flat_pre,flat_stall,children_stall,threads_per_s,bt_*}.txt
cd "$(dirname "$0")/.."
OUT=$PWD/perf_stall31; mkdir -p $OUT
env OPTIBRB_COMPACT_COMMITTEES=1 OPTIBRB_NO_BID_LATENCY_LOG=1 OPTIBRB_ACK_MS=10 OPTIBRB_CLIENT_WINDOW=800 \
  N=31 F=10 NET=eth RPH=1 CPH=8 PROTOCOLS=optibrb RATES=4000 SEEDS=0 TIME=00:04:00 ANALYSIS_MARGIN_MIN=11 \
  MAX_TRIES=1 KEEP_LOGS=1 OPTIBRB_BINARY=$PWD/build_diag/main TAG=diag31_perf \
  bash das5/sweep_scale.sh > $OUT/sweep.log 2>&1 &
until J=$(grep -o "Submitted batch job [0-9]*" $OUT/sweep.log | grep -o "[0-9]*$"); do sleep 5; done
echo "job=$J"
until B=$(squeue -h -j $J -o %B 2>/dev/null) && [ -n "$B" ] && [ "$B" != "(null)" ] && [ -s das5_runs/$J/logs/node-2.host ]; do sleep 5; done
H=$(cat das5_runs/$J/logs/node-2.host); echo "batch=$B node-2 host=$H"
L=/local/$USER/optibrb_$J/node-2.log
until srun --overlap --jobid=$J -w $B -N1 -n1 grep -q "node-2 epoch 15: avg" $L 2>/dev/null; do sleep 3; done
echo "epoch 15 seen at $(date +%T)"
srun --overlap --jobid=$J -w $H -N1 -n1 bash -c "
  P=\$(pgrep -f \"^[^ ]*/main node-2 \" | head -1); echo pid=\$P
  D=/local/\$USER/perf_stall.data
  perf record -F 199 --call-graph dwarf,8192 -p \$P -o \$D -- sleep 35 > /dev/null 2>&1 &
  sleep 14; gdb -p \$P -batch -ex 'thread apply all bt 25' > $OUT/bt_14s.txt 2>&1
  sleep 3;  gdb -p \$P -batch -ex 'thread apply all bt 25' > $OUT/bt_17s.txt 2>&1
  wait
  date +%T > $OUT/perf_done_at.txt
  perf script -i \$D -F tid,time 2>/dev/null | awk '{split(\$2,a,\".\"); s=a[1]; c[s\" \"\$1]++} END{for(k in c) print k, c[k]}' | sort -n > $OUT/threads_per_s.txt
  perf report -i \$D --stdio --no-children --sort comm,dso,symbol --percent-limit 0.5 --time 0%-25% 2>/dev/null | grep -E '^ +[0-9]' | head -50 > $OUT/flat_pre.txt
  perf report -i \$D --stdio --no-children --sort comm,dso,symbol --percent-limit 0.5 --time 35%-75% 2>/dev/null | grep -E '^ +[0-9]' | head -50 > $OUT/flat_stall.txt
  perf report -i \$D --stdio --children --sort symbol --percent-limit 2 -g none --time 35%-75% 2>/dev/null | grep -E '^ +[0-9]' | head -60 > $OUT/children_stall.txt
  rm -f \$D"
wait
echo PERF_STALL31_DONE
