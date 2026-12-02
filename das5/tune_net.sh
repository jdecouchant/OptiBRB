#!/bin/bash
# Network tuning sweep: Salticidae I/O worker threads and recv chunk size.
# n=13, f=1, 45k msg/s (above both protocols' capacity, so throughput =
# capacity), OptiBRB (compact refs) and B-BRB, 2-min runs, one binary.
# Config = <nworker>:<recv_chunk_kb>; 1:64 is the current default.
cd "$(dirname "$0")/.."
export DEPS_PREFIX=/var/scratch/jdecouch/optibrb_deps
export OPTIBRB_BINARY=$PWD/build_tn/main OPTIBRB_COMPACT_COMMITTEES=1
until grep -q TEST_SHUTDOWN_DONE test_shutdown.log; do sleep 30; done
for cfg in 1:64 1:4 1:16 2:16 3:16; do
  nw=${cfg%%:*}; kb=${cfg#*:}
  OPTIBRB_NWORKER=$nw OPTIBRB_RECV_CHUNK_KB=$kb \
  N=13 F=1 NET=eth RPH=1 CPH=1 RATES="45000" PROTOCOLS="optibrb bonomi" SEEDS="0" \
    TAG=tune_net_nw${nw}_rc${kb} TIME=00:02:00 MAX_TRIES=2 bash das5/sweep_scale.sh
done
echo TUNE_NET_DONE
