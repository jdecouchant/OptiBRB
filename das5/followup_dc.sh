#!/usr/bin/env bash
# Follow-up to the DSN resubmission (2026-12-03 afternoon): transient-asynchrony
# tests for dispute expiry, plus extra seeds. Same setup as selective_dc.sh.
# Waits until selective_dc.sh has finished and no job is running.
# Log: followup_dc.log, done list followup_dc.done, ends FOLLOWUP_DC_DONE.
cd "$(dirname "$0")/.."
export OPTIBRB_COMPACT_COMMITTEES=1 OPTIBRB_NO_BID_LATENCY_LOG=1 OPTIBRB_VICTIMS=4,5,6
BIN=$PWD/build_dc/main
DONE=followup_dc.done; touch $DONE
COMMON="PROTOCOLS=optibrb F=3 BOOT=5 ANALYSIS_MARGIN_MIN=7 SAVE_SUMMARY=1 RECOVERY_MS=1000 RATES=10000 OPTIBRB_BINARY=$BIN OPTIBRB_ACK_MS=10 OPTIBRB_CLIENT_WINDOW=800"
E30="EPOCHS=30 TIME=00:07:00"
E40="EPOCHS=40 TIME=00:08:00"
DCX="OPTIBRB_DISPUTE=1 OPTIBRB_DISPUTE_EXPIRY=5"
JOBS=()
# Transient asynchrony: processes 1-3 are correct but unreachable (partition,
# all messages dropped) or late (2.5 s delay) for 8 epochs, then correct.
JOBS+=("async_part_dcx BYZ_TYPE=silent SWITCH_EPOCH=8 SWITCHED_TYPE=none SEEDS=0 $E40 $DCX")
JOBS+=("async_delay_dcx BYZ_TYPE=slow:2500 SWITCH_EPOCH=8 SWITCHED_TYPE=none SEEDS=0 $E40 $DCX")
for s in 42 123; do
  JOBS+=("async_part_dcx BYZ_TYPE=silent SWITCH_EPOCH=8 SWITCHED_TYPE=none SEEDS=$s $E40 $DCX")
done
# Extra seeds for the paper's dispute results.
for s in 42 123; do
  JOBS+=("sel_f3_dcx BYZ_TYPE=selective:1.0 SEEDS=$s $E30 $DCX")
  JOBS+=("sel_f3_off BYZ_TYPE=selective:0.5 SEEDS=$s $E30 OPTIBRB_DISPUTE=0")
  JOBS+=("sel_f3_dc2 BYZ_TYPE=selective:0.5 SEEDS=$s $E30 OPTIBRB_DISPUTE=1")
done
while pgrep -f "bash das5/selective_dc.sh" >/dev/null || [ -n "$(squeue -u $USER -h)" ]; do
  echo "[wait] previous driver or job still running ($(date +%T))"; sleep 60; done
for j in "${JOBS[@]}"; do
  grep -qxF -- "$j" $DONE && continue
  set -- $j; tag=$1; shift
  echo "===== JOB $tag $* ($(date "+%F %T"))"
  env MAX_TRIES=2 N=13 NET=eth RPH=1 CPH=1 $COMMON "$@" TAG=$tag bash das5/sweep_scale.sh
  echo "$j" >> $DONE
done
echo FOLLOWUP_DC_DONE
