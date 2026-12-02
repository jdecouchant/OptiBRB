#!/usr/bin/env bash
# Fig. 2/3 rerun for OptiBRB with compact committee references (2026-11-30).
# Same grid as sweep_throughput_parallel.sh (n=13, dedicated nodes, 1 GbE,
# 3 min runs, recovery 500 s, initial reputation 1.0); baselines unchanged.
cd "$(dirname "$0")/.."
until grep -q TABLE2_DONE table2_compact.log; do sleep 30; done
export OPTIBRB_BINARY=$PWD/build_compact/main OPTIBRB_COMPACT_COMMITTEES=1 MAX_TRIES=3
for seed in 0 42 123; do
  for f in 1 2 4; do
    case $f in
      1) rates="10000 20000 30000 35000 40000 45000 50000 60000 70000" ;;
      2) rates="10000 20000 30000 35000 40000 45000 50000" ;;
      4) rates="10000 20000 30000 35000 40000" ;;
    esac
    N=13 F=$f NET=eth RPH=1 CPH=1 RATES="$rates" PROTOCOLS="optibrb" SEEDS="$seed" \
      TAG=fig2_compact TIME=00:03:00 bash das5/sweep_scale.sh
  done
done
echo FIG2_DONE
