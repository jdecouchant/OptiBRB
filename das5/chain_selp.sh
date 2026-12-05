#!/usr/bin/env bash
# 2026-12-03: restart rerun_nolog.sh with the P5 selective-probability sweep.
# The old driver was killed; wait for its in-flight run to finish, then restart.
cd "$(dirname "$0")/.."
while pgrep -f "bash das5/sweep_scale.sh" >/dev/null || [ -n "$(squeue -u $USER -h)" ]; do sleep 20; done
echo "=== RESTART with P5 selective sweep $(date "+%F %T")" >> rerun_nolog.log
exec bash das5/rerun_nolog.sh >> rerun_nolog.log 2>&1
