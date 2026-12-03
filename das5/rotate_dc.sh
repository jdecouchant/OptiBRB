#!/usr/bin/env bash
# Victim-rotation runs after the DSN resubmission (2026-12-03 afternoon): transient-asynchrony
# tests for dispute expiry, plus extra seeds. Same setup as selective_dc.sh.
# Waits until selective_dc.sh has finished and no job is running.
# Log: rotate_dc.log, done list rotate_dc.done, ends ROTATE_DC_DONE.
cd "$(dirname "$0")/.."
export OPTIBRB_COMPACT_COMMITTEES=1 OPTIBRB_NO_BID_LATENCY_LOG=1 OPTIBRB_VICTIMS=4,5,6
BIN=$PWD/build_dc2/main
DONE=rotate_dc.done; touch $DONE
COMMON="PROTOCOLS=optibrb F=3 BOOT=5 ANALYSIS_MARGIN_MIN=7 SAVE_SUMMARY=1 RECOVERY_MS=1000 RATES=10000 OPTIBRB_BINARY=$BIN OPTIBRB_ACK_MS=10 OPTIBRB_CLIENT_WINDOW=800"
E30="EPOCHS=30 TIME=00:07:00"
E40="EPOCHS=40 TIME=00:08:00"
DCX="OPTIBRB_DISPUTE=1 OPTIBRB_DISPUTE_EXPIRY=5"
JOBS=()
# Victim rotation (reviewer: attacker rotates victims as disputes expire).
# Attackers 1-3 starve the victim set {4,5,6}, {7,8,9}, {10,11,12} in turn.
ROT="BYZ_TYPE=selective:1.0 OPTIBRB_VICTIM_SETS=4,5,6;7,8,9;10,11,12"
JOBS+=("rot50_dcx $ROT OPTIBRB_VICTIM_ROTATE_S=50 SEEDS=0 $E40 $DCX")
JOBS+=("rot100_dcx $ROT OPTIBRB_VICTIM_ROTATE_S=100 SEEDS=0 $E40 $DCX")
JOBS+=("rot50_off $ROT OPTIBRB_VICTIM_ROTATE_S=50 SEEDS=0 $E40 OPTIBRB_DISPUTE=0")
while pgrep -f "bash das5/(selective|followup)_dc.sh" >/dev/null || [ -n "$(squeue -u $USER -h)" ]; do
  echo "[wait] previous driver or job still running ($(date +%T))"; sleep 60; done
for j in "${JOBS[@]}"; do
  grep -qxF -- "$j" $DONE && continue
  set -- $j; tag=$1; shift
  echo "===== JOB $tag $* ($(date "+%F %T"))"
  env MAX_TRIES=2 N=13 NET=eth RPH=1 CPH=1 $COMMON "$@" TAG=$tag bash das5/sweep_scale.sh
  echo "$j" >> $DONE
done
echo ROTATE_DC_DONE
