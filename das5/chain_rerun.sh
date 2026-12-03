#!/usr/bin/env bash
# Restart the overnight queue (rerun_nolog.sh) once the selective, follow-up and
# rotation drivers are done and no job is running.
cd "$(dirname "$0")/.."
while pgrep -f "bash das5/(selective|followup|rotate)_dc.sh" >/dev/null || [ -n "$(squeue -u $USER -h)" ]; do sleep 60; done
echo "=== RESTART after dispute-control drivers $(date "+%F %T")" >> rerun_nolog.log
exec bash das5/rerun_nolog.sh >> rerun_nolog.log 2>&1
