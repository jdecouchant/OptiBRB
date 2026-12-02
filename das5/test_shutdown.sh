#!/bin/bash
# Check launch.sh fixes (log linking by name, client-first drain) at the
# Fig. 3 setting where the old analysis showed 1/n offered-load deficit
# and 139-209k "lost" messages: n=13, f=1, 30k msg/s.
cd "$(dirname "$0")/.."
export DEPS_PREFIX=/var/scratch/jdecouch/optibrb_deps
export OPTIBRB_BINARY=$PWD/build_mm4/main OPTIBRB_COMPACT_COMMITTEES=1
N=13 F=1 NET=eth RPH=1 CPH=1 RATES="30000" PROTOCOLS="optibrb bonomi" SEEDS="0" \
  TAG=test_shutdown_fix TIME=00:02:00 MAX_TRIES=2 bash das5/sweep_scale.sh
echo TEST_SHUTDOWN_DONE
