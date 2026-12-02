#!/usr/bin/env bash
# Overnight progress summary: bash das5/status.sh
cd "$(dirname "$0")/.."
date
echo "--- drivers running:"
pgrep -u "$USER" -fa "^bash das5/[a-z0-9_]+\.sh" || echo "(none)"
echo "--- SLURM:"; squeue -u "$USER" -h -o "%i %D %M %l %j" || true
echo "--- runs done per experiment folder:"
for d in das5_runs/*/; do
  n=$(find "$d" -maxdepth 1 -mindepth 1 -type d ! -name "unhealthy_*" ! -name "stuck_*" | wc -l)
  u=$(find "$d" -maxdepth 1 -mindepth 1 -type d -name "unhealthy_*" | wc -l)
  printf "  %-28s %3d done  %2d retried\n" "$(basename "$d")" "$n" "$u"
done
echo "--- master blocks:"; grep -H "===== BLOCK" *.log | tail -6 2>/dev/null
echo "--- problems (last 10):"
grep -hE "UNHEALTHY|ERROR|WARNING|quota|a run failed" *.log 2>/dev/null | tail -10
quota -s 2>/dev/null | tail -1
