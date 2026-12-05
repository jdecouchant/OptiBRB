#!/usr/bin/env bash
# 2026-12-03: the 40-epoch rotation / transient-asynchrony runs hit the Slurm
# time limit inside save_run_summary.py, so they have no summary/. Their raw
# logs survive on node008:/local/jdecouch/optibrb_<job>. Regenerate summary/
# there (niced, idle I/O), only while a 10k selective-sweep run (unsaturated)
# is in progress, so no throughput-peak or tail-latency measurement is disturbed.
# Log: resummarize.log, ends RESUMMARIZE_DONE.
cd "$(dirname "$0")/.."
ROOT=$PWD
RUNS="das5_runs/rot50_dcx/optibrb_10000_13_3_selective-1.0_seed_0
das5_runs/rot100_dcx/optibrb_10000_13_3_selective-1.0_seed_0
das5_runs/rot50_off/optibrb_10000_13_3_selective-1.0_seed_0
das5_runs/async_part_dcx/optibrb_10000_13_3_silent-to-none-at8_seed_0
das5_runs/async_part_dcx/optibrb_10000_13_3_silent-to-none-at8_seed_42
das5_runs/async_part_dcx/optibrb_10000_13_3_silent-to-none-at8_seed_123
das5_runs/async_delay_dcx/optibrb_10000_13_3_slow-2500-to-none-at8_seed_0
das5_runs/async_dcx/optibrb_10000_13_3_slow-4000-to-none-at8_seed_0"
sel_running() { grep "^===== JOB" rerun_nolog.log | tail -1 | grep -q "^===== JOB sel_f3_" \
                && [ -n "$(squeue -u $USER -h)" ]; }
for r in $RUNS; do
  [ -f $r/summary/windows_10s.csv ] && { echo "skip $r"; continue; }
  job=$(basename $r/*_optibrb.out _optibrb.out)
  until sel_running; do sleep 60; done
  echo "=== $r (job $job) $(date "+%F %T")"
  ln -sfn /local/$USER/optibrb_$job $r/logs
  timeout 3h ssh -o BatchMode=yes node008 "cd $ROOT && nice -n 19 ionice -c3 learning/.env/bin/python3 das5/save_run_summary.py $r --byz-nodes 1,2,3 --force > $r/summary_stdout.txt 2>&1"
  rm -f $r/logs
  ls $r/summary/windows_10s.csv && tail -1 $r/summary/windows_10s.csv
done
echo RESUMMARIZE_DONE
