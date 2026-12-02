#!/usr/bin/env bash
cd "$(dirname "$0")/.."
for t in pdelay:0.5:300 reporting; do
  if [[ $t == reporting ]]; then bt=none; rep=1; else bt=$t; rep=0; fi
  OPTIBRB_BINARY=$PWD/build_v2/main OPTIBRB_COMPACT_COMMITTEES=1 MAX_TRIES=1 \
    BYZ_TYPE=$bt REPORTING=$rep EPOCHS=6 RECOVERY_MS=1000 BOOT=2 \
    N=13 F=4 NET=eth RPH=3 CPH=8 RATES="5000" PROTOCOLS="optibrb" SEEDS="0" \
    TAG=attack_smoke TIME=00:03:00 bash das5/sweep_scale.sh
done
echo ATTACKSMOKE_DONE
