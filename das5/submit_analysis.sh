#!/usr/bin/env bash
# Submit das5/analyze_results.py as a SLURM batch job.
#
# Everything you pass on the command line is forwarded verbatim to
# analyze_results.py, so use it exactly like the python script:
#
#   bash das5/submit_analysis.sh das5_runs/<job_id> --csv
#   bash das5/submit_analysis.sh das5_runs/<job_id> --byz-nodes 1,2,3 --csv
#   bash das5/submit_analysis.sh das5_runs/<job_id>/logs --warmup-s 10 --csv
#
# SLURM resources are configured via environment variables so they never
# collide with the analysis flags:
#   ANALYSIS_TIME   SLURM wall-clock limit   (default 00:10:00)
#   ANALYSIS_MEM    memory per job           (default 4G)
#   ANALYSIS_CPUS   cpus per task            (default 2)
#
#   ANALYSIS_MEM=8G bash das5/submit_analysis.sh das5_runs/<job_id> --csv
#
# The job's console output (the throughput/latency summary) is written to
# <run_dir>/analysis/slurm_<jobid>.out. If --csv is passed, the per-message
# latency and throughput time-series CSVs land in <run_dir>/analysis/ too.

set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
SCRIPT="$ROOT/das5/analyze_results.py"

if [ "$#" -lt 1 ] || [ "$1" = "-h" ] || [ "$1" = "--help" ]; then
    sed -n '2,22p' "$0" | sed 's/^# \{0,1\}//'
    echo ""
    echo "--- analyze_results.py options ---"
    python3 "$SCRIPT" --help 2>/dev/null || true
    exit 0
fi

if [ ! -f "$SCRIPT" ]; then
    echo "ERROR: analysis script not found: $SCRIPT" >&2
    exit 1
fi

# Prefer the project venv python (3.10, same one run_epochs.sh uses); fall back
# to system python3. The script is stdlib-only, so either works.
PYTHON="$ROOT/learning/.env/bin/python3"
[ -x "$PYTHON" ] || PYTHON="python3"

# First positional argument (the first token that is not a flag) is the run dir;
# used only to decide where to place the job's output. All args are still
# forwarded to the python script unchanged.
RUN_DIR=""
for arg in "$@"; do
    case "$arg" in
        -*) ;;                 # skip flags
        *) RUN_DIR="$arg"; break ;;
    esac
done

# Place output under <run_dir>/analysis when run_dir is a directory; if the user
# pointed at a .../logs dir, hop up to its parent so output sits beside it.
if [ -n "$RUN_DIR" ] && [ -d "$RUN_DIR" ]; then
    if [ "$(basename "$RUN_DIR")" = "logs" ]; then
        OUT_BASE="$(dirname "$RUN_DIR")/analysis"
    else
        OUT_BASE="$RUN_DIR/analysis"
    fi
else
    OUT_BASE="$(pwd)/analysis"
fi
mkdir -p "$OUT_BASE"

# SLURM resource knobs (env-overridable so they don't clash with analysis args).
ANALYSIS_TIME="${ANALYSIS_TIME:-00:10:00}"
ANALYSIS_MEM="${ANALYSIS_MEM:-4G}"
ANALYSIS_CPUS="${ANALYSIS_CPUS:-2}"

# Run from the same directory the user submitted from, so relative paths in the
# forwarded arguments (e.g. das5_runs/<id>) resolve exactly as they would
# interactively.
SUBMIT_PWD="$(pwd)"

# Safely quote every forwarded argument for embedding in the batch script.
ARGS_QUOTED="$(printf ' %q' "$@")"

echo "=== OptiBRB analysis submit ==="
echo "  python     : $PYTHON"
echo "  script     : $SCRIPT"
echo "  args       :$ARGS_QUOTED"
echo "  output dir : $OUT_BASE"
echo "  slurm      : time=$ANALYSIS_TIME mem=$ANALYSIS_MEM cpus=$ANALYSIS_CPUS"
echo ""

sbatch \
    --job-name=optibrb-analysis \
    --nodes=1 --ntasks=1 \
    --cpus-per-task="$ANALYSIS_CPUS" \
    --mem="$ANALYSIS_MEM" \
    --time="$ANALYSIS_TIME" \
    --output="$OUT_BASE/slurm_%j.out" \
    <<EOF
#!/usr/bin/env bash
set -euo pipefail
cd "$SUBMIT_PWD"
echo "[analysis] host=\$(hostname) job=\${SLURM_JOB_ID:-?}"
echo "[analysis] running: $PYTHON $SCRIPT$ARGS_QUOTED"
echo ""
exec "$PYTHON" "$SCRIPT"$ARGS_QUOTED
EOF
