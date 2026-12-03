#!/usr/bin/env bash
# Selective omission attack vs dispute control (2026-12-03, reviewer W1).
# f=3 attackers (1,2,3) drop each message to victims 4,5,6 with probability P
# (BYZ_TYPE=selective:P, binary build_dc). Dispute control on/off via
# OPTIBRB_DISPUTE (learning/final_learning.py). Same setup as the nlw attack
# runs: no per-bid log line, client window 800, recovery timeout 1 s.
# Waits until the rerun_nolog queue driver is stopped and no job is running.
# Log: selective_dc.log, done list selective_dc.done, ends SELECTIVE_DC_DONE.
cd "$(dirname "$0")/.."
export OPTIBRB_COMPACT_COMMITTEES=1 OPTIBRB_NO_BID_LATENCY_LOG=1 OPTIBRB_VICTIMS=4,5,6
BIN=$PWD/build_dc/main
DONE=selective_dc.done; touch $DONE
COMMON="PROTOCOLS=optibrb F=3 EPOCHS=30 BOOT=5 TIME=00:07:00 ANALYSIS_MARGIN_MIN=8 SAVE_SUMMARY=1 RECOVERY_MS=1000 RATES=10000 OPTIBRB_BINARY=$BIN OPTIBRB_ACK_MS=10 OPTIBRB_CLIENT_WINDOW=800"
JOBS=()
# 11:47: reviewer asks for K and a transient-asynchrony test: processes 1-3 delay every
# message by 4 s (> epoch-end margin) for 8 epochs, then become correct (switch to none).
JOBS+=("sel_f3_dcx BYZ_TYPE=selective:1.0 SEEDS=0 OPTIBRB_DISPUTE=1 OPTIBRB_DISPUTE_EXPIRY=5")
JOBS+=("async_dcx BYZ_TYPE=slow:4000 SWITCH_EPOCH=8 SWITCHED_TYPE=none SEEDS=0 OPTIBRB_DISPUTE=1 OPTIBRB_DISPUTE_EXPIRY=5")
JOBS+=("sel_f3_off BYZ_TYPE=selective:0.1 SEEDS=0 OPTIBRB_DISPUTE=0")
JOBS+=("sel_f3_dc2 BYZ_TYPE=selective:0.1 SEEDS=0 OPTIBRB_DISPUTE=1")
for s in 42 123; do
  JOBS+=("sel_f3_off BYZ_TYPE=selective:1.0 SEEDS=$s OPTIBRB_DISPUTE=0")
  JOBS+=("sel_f3_dc2 BYZ_TYPE=selective:1.0 SEEDS=$s OPTIBRB_DISPUTE=1")
done
while pgrep -f "das5/rerun_nolog.sh" >/dev/null || [ -n "$(squeue -u $USER -h)" ]; do
  echo "[wait] queue driver or job still running ($(date +%T))"; sleep 60; done
for j in "${JOBS[@]}"; do
  grep -qxF -- "$j" $DONE && continue
  set -- $j; tag=$1; shift
  echo "===== JOB $tag $* ($(date "+%F %T"))"
  env MAX_TRIES=2 N=13 NET=eth RPH=1 CPH=1 $COMMON "$@" TAG=$tag bash das5/sweep_scale.sh
  echo "$j" >> $DONE
done
echo SELECTIVE_DC_DONE
