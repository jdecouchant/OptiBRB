#!/usr/bin/env bash
# Master queue, fault-free part (restarted 2026-11-30 ~22:30 without the attack
# blocks, which wait for the compact-mode recovery fix).
# Master queue (started 2026-11-30 ~21:40): recompute every figure/table of
# the paper with the compact (4-byte) committee encoding, then the extra
# experiments for the reviewer response. Runs alongside fig2_compact.sh
# (OptiBRB Fig. 2/3) and table2_both.sh (Table II).
#
# Every block is independent: a failed block is logged and the queue moves on.
# Jobs whose SLURM limit exceeds 15 min only start between 20:00 and 07:00
# (DAS5 daytime rule). Progress: grep -E "BLOCK|done:|UNHEALTHY|ERROR" master.log
cd "$(dirname "$0")/.."
V2=$PWD/build_v2/main          # compact refs + timer fix + pdelay/pomit + runtime reporting attack
C4=$PWD/build_compact/main     # binary of the running Fig. 2/3 OptiBRB sweep
export OPTIBRB_COMPACT_COMMITTEES=1

night_only() {  # wait until 20:00-07:00
    while h=$((10#$(date +%H))); (( h >= 7 && h < 20 )); do sleep 300; done
}
block() { echo "===== BLOCK $* ($(date '+%F %T'))"; }

# ---- P2: Fig. 2/3 baselines, same grid as the OptiBRB sweep ------------------
block "P2 Fig. 2/3 baselines (Bracha, B-BRB)"
for seed in 0 42 123; do
  for f in 1 2 4; do
    case $f in
      1) rates="10000 20000 30000 35000 40000 45000 50000 60000 70000" ;;
      2) rates="10000 20000 30000 35000 40000 45000 50000" ;;
      4) rates="10000 20000 30000 35000 40000" ;;
    esac
    OPTIBRB_BINARY=$C4 MAX_TRIES=3 N=13 F=$f NET=eth RPH=1 CPH=1 RATES="$rates" \
      PROTOCOLS="bracha bonomi" SEEDS="$seed" TAG=fig2_compact TIME=00:03:00 \
      bash das5/sweep_scale.sh
  done
done

# ---- A1: payload sweep (Reviewer A) ------------------------------------------
block "A1 payload sweep"
for b in 8 64 256 1024 16384; do
  OPTIBRB_BINARY=$PWD/build_pl$b/main MAX_TRIES=2 N=13 F=4 NET=eth RPH=1 CPH=1 RATES="200" \
    PROTOCOLS="optibrb bracha bonomi" SEEDS="0" TAG=payload_n13_f4_${b}B TIME=00:02:00 \
    bash das5/sweep_scale.sh
done

# ---- A2: n=31 with compact encoding, 3 protocols, 2 seeds --------------------
block "A2 n=31 saturation (compact)"
OPTIBRB_BINARY=$C4 MAX_TRIES=3 ANALYSIS_MARGIN_MIN=11 N=31 F=10 NET=eth RPH=1 CPH=8 \
  RATES="4000 6000 8000 10000 12000" PROTOCOLS="optibrb bracha bonomi" SEEDS="0 42" \
  TAG=sat_n31_compact TIME=00:04:00 bash das5/sweep_scale.sh

# ---- A3: n=61 stuck-replica capture (logs + per-thread CPU kept) --------------
block "A3 n=61 capture"
OPTIBRB_BINARY=$C4 MAX_TRIES=1 CPU_SAMPLE=1 KEEP_LOGS=1 ANALYSIS_MARGIN_MIN=11 N=61 F=20 \
  NET=eth RPH=3 CPH=8 RATES="1000" PROTOCOLS="optibrb" SEEDS="0 42" TAG=capture_n61 \
  TIME=00:04:00 bash das5/sweep_scale.sh

block "ALL DONE"
echo MASTER_FF_DONE
