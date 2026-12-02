#!/usr/bin/env bash
# Client flow control (branch client-flow-control, binary build_fc) against the
# f=3 equivocation collapse at 10k msg/s (static attack, same settings as the
# paper_static_f3 runs). OPTIBRB_CLIENT_WINDOW = max outstanding broadcasts per
# client (13 clients: W=800 -> ~10.4k in flight in total, which drains in
# ~0.35 s on the optimistic path, below the 1 s recovery timeout).
cd "$(dirname "$0")/.."
export OPTIBRB_BINARY=$PWD/build_fc/main OPTIBRB_COMPACT_COMMITTEES=1
until grep -q "TUNE_NET_DONE" tune_net.log; do sleep 60; done
block() { echo "===== BLOCK $* ($(date "+%F %T"))"; }
p() { local tag=$1; shift
      env "$@" MAX_TRIES=2 N=13 NET=eth RPH=1 CPH=1 PROTOCOLS=optibrb TAG=$tag bash das5/sweep_scale.sh; }
EQ="F=3 BYZ_TYPE=equivocate EPOCHS=30 RECOVERY_MS=1000 BOOT=5 TIME=00:12:00 SAVE_SUMMARY=1 RATES=10000"

block "smoke: fault-free f=1 10k, W=800"
p flow_smoke OPTIBRB_ACK_MS=10 OPTIBRB_CLIENT_WINDOW=800 F=1 BYZ_TYPE=none RATES=10000 SEEDS=0 TIME=00:04:00
R=das5_runs/flow_smoke/optibrb_10000_13_1_seed_0
T=$(grep -m1 -oP "THROUGHPUT:\s+\K[0-9.]+" $R/analysis/slurm_local.out 2>/dev/null)
F=$(grep -c "completed=" $R/net/flow.txt 2>/dev/null)
echo "smoke: throughput=$T flow_lines=$F"
if [[ -z "$T" ]] || (( ${T%.*} < 9500 )) || (( ${F:-0} == 0 )); then echo "SMOKE FAILED"; exit 1; fi

block "equivocate f=3 10k, W=800, 3 seeds"
p flow_equiv_w800 OPTIBRB_ACK_MS=10 OPTIBRB_CLIENT_WINDOW=800 $EQ SEEDS="0 42 123"
block "control: same binary, open loop"
p flow_equiv_off $EQ SEEDS=0
block "equivocate f=3 10k, W=400"
p flow_equiv_w400 OPTIBRB_ACK_MS=10 OPTIBRB_CLIENT_WINDOW=400 $EQ SEEDS=0
echo FLOW_EQUIV_DONE
