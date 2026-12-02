#!/usr/bin/env bash
# 2026-12-01: equivocation f=3 collapses at 10k/s even in bitmap mode (recovery
# path saturates during bootstrapping, latency > timeout keeps every broadcast in
# recovery). Does it hold at 5k/s?
cd "$(dirname "$0")/.."
export OPTIBRB_COMPACT_COMMITTEES=1
OPTIBRB_BINARY=$PWD/build_v3/main MAX_TRIES=2 ANALYSIS_MARGIN_MIN=9 N=13 F=3 NET=eth RPH=1 CPH=1 RATES=5000 \
  SEEDS=0 PROTOCOLS=optibrb TAG=diag_equiv_rate TIME=00:06:00 SAVE_SUMMARY=1 EPOCHS=30 BOOT=5 \
  BYZ_TYPE=equivocate RECOVERY_MS=1000 bash das5/sweep_scale.sh
echo DIAG_DONE
