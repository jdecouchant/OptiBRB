#!/usr/bin/env bash
# Diagnostic 2026-12-01: are the f=3 attack collapses (timeline silent rt100: 3.5k/s,
# static equivocate: 2.6k/s) caused by the compact encoding? Same runs, bitmap mode.
cd "$(dirname "$0")/.."
export OPTIBRB_COMPACT_COMMITTEES=0
d() { env "$@" OPTIBRB_BINARY=$PWD/build_v2/main MAX_TRIES=2 ANALYSIS_MARGIN_MIN=9 N=13 F=3 NET=eth RPH=1 CPH=1 \
      RATES=10000 SEEDS=0 PROTOCOLS=optibrb TAG=diag_bitmap_attacks TIME=00:06:00 SAVE_SUMMARY=1 EPOCHS=30 BOOT=5 \
      bash das5/sweep_scale.sh; }
d BYZ_TYPE=silent RECOVERY_MS=100
d BYZ_TYPE=equivocate RECOVERY_MS=1000
echo DIAG_DONE
