#!/usr/bin/env bash
# Overnight queue (2026-11-30 -> 12-01), after the Fig. 2 compact sweep and n=31 saturation.
#  1. f=4 attacks at n=13 (static silent/slow/equivocate, reporting, probabilistic delay,
#     probabilistic omission), recovery timeout 100 ms; delay attacks also at 1 s.
#  2. payload-size sweep at n=13, f=4 (bytes per broadcast, all three protocols)
cd "$(dirname "$0")/.."
until grep -q FIG2_DONE fig2_compact.log && grep -q SATN31_DONE sat_n31.log && grep -q BUILDS_DONE build_variants.log; do sleep 60; done
grep -q FAILED build_variants.log && { echo "build failed, aborting"; exit 1; }
set -x

# Recovery timeout 100 ms (fault-free p95 < 2 ms at this load). At 1 s, a
# 300 ms delay never triggers recovery (latency cost only).
attack() {  # attack <type> <recovery_ms>
  local t=$1 bt=$1 rep=0
  [[ $t == reporting ]] && { bt=none; rep=1; }
  OPTIBRB_BINARY=$PWD/build_v2/main OPTIBRB_COMPACT_COMMITTEES=1 MAX_TRIES=2 \
    BYZ_TYPE=$bt REPORTING=$rep EPOCHS=30 RECOVERY_MS=$2 BOOT=5 \
    N=13 F=4 NET=eth RPH=1 CPH=1 RATES="10000" PROTOCOLS="optibrb" SEEDS="0" \
    TAG=attacks_n13_f4_rt$2 TIME=00:20:00 bash das5/sweep_scale.sh
}
for t in silent slow:300 equivocate reporting pdelay:0.05:300 pdelay:0.2:300 pdelay:0.5:300 pomit:0.05 pomit:0.2; do
  attack "$t" 100
done
for t in pdelay:0.05:300 pdelay:0.2:300 pdelay:0.5:300; do
  attack "$t" 1000
done

# 2. payload sweep
for b in 8 64 256 1024 16384; do
  OPTIBRB_BINARY=$PWD/build_pl$b/main OPTIBRB_COMPACT_COMMITTEES=1 MAX_TRIES=2 \
    N=13 F=4 NET=eth RPH=1 CPH=1 RATES="200" PROTOCOLS="optibrb bracha bonomi" SEEDS="0" \
    TAG=payload_n13_f4_${b}B TIME=00:02:00 bash das5/sweep_scale.sh
done
echo NIGHT_DONE
