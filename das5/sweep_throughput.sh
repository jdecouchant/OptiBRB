#!/usr/bin/env bash
# Throughput sweep: for each seed, f and input rate, run an OptiBRB experiment
# and a Bracha experiment, analyze each, drop the raw logs, and rename the run
# directory to das5_runs/<protocol>_<rate>_13_<f>_seed_<seed>.
#
# Runs sequentially (each job must finish before the next is submitted), so
# start it from the login node under nohup/tmux:
#   nohup bash das5/sweep_throughput.sh > sweep.log 2>&1 &
set -euo pipefail

cd "$(dirname "$0")/.."

N=13
F_VALUES=(1 2 4)
RATES=(5000 10000 15000 17500 22500 25000 30000)
SEEDS=(0 42 123)
INITIAL_REPUTATION="1.0,1.0,1.0,1.0,1.0,1.0,1.0,1.0,1.0,1.0,1.0,1.0,1.0"

# Extract the job id from sbatch's "Submitted batch job <id>" line.
job_id_from() {
    grep -o 'Submitted batch job [0-9]*' <<<"$1" | grep -o '[0-9]*' || true
}

# Block until the SLURM job leaves the queue (finished, failed, or cancelled).
wait_for_job() {
    local id=$1
    echo "[sweep] waiting for job $id ..."
    while squeue -h -j "$id" 2>/dev/null | grep -q .; do
        sleep 20
    done
    echo "[sweep] job $id finished"
}

# Run one experiment end-to-end: submit, wait, analyze, drop logs, rename.
#   run_one <protocol> <f> <rate> <seed> [extra submit.sh flags...]
run_one() {
    local protocol=$1 f=$2 rate=$3 seed=$4
    shift 4

    local dest="das5_runs/${protocol}_${rate}_${N}_${f}_seed_${seed}"
    if [[ -e "$dest" ]]; then
        echo "[sweep] SKIP $protocol f=$f rate=$rate seed=$seed: $dest already exists"
        return 0
    fi

    echo ""
    echo "=== [sweep] $protocol f=$f rate=$rate seed=$seed ==="

    # submit.sh requires exactly f byz-node entries; with --byz-type none
    # they behave honestly, so just list nodes 1..f.
    local byz_nodes
    byz_nodes=$(seq -s, 1 "$f")

    # 1. Submit the experiment and wait for it.
    local out
    if ! out=$(bash das5/submit.sh \
        --n "$N" --f "$f" \
        --byz-nodes "$byz_nodes" --byz-type none \
        --protocol "$protocol" \
        --delay-ms 0 \
        --time 00:03:00 \
        --desired-rate "$rate" \
        --seed "$seed" \
        "$@"); then
        echo "$out"
        echo "[sweep] ERROR: submit.sh failed, aborting" >&2
        exit 1
    fi
    echo "$out"
    local run_id
    run_id=$(job_id_from "$out")
    if [[ -z "$run_id" ]]; then
        echo "[sweep] ERROR: could not parse run job id, aborting" >&2
        exit 1
    fi
    wait_for_job "$run_id"

    local run_dir="das5_runs/$run_id"
    if [[ ! -d "$run_dir" ]]; then
        echo "[sweep] ERROR: $run_dir does not exist after job $run_id, aborting" >&2
        exit 1
    fi

    # 2. Submit the analysis job and wait for it.
    if ! out=$(bash das5/submit_analysis.sh "$run_dir" --warmup-s 0); then
        echo "$out"
        echo "[sweep] ERROR: submit_analysis.sh failed, aborting" >&2
        exit 1
    fi
    echo "$out"
    local analysis_id
    analysis_id=$(job_id_from "$out")
    if [[ -z "$analysis_id" ]]; then
        echo "[sweep] ERROR: could not parse analysis job id, aborting" >&2
        exit 1
    fi
    wait_for_job "$analysis_id"

    # 3. Drop the raw logs (the analysis output is what we keep).
    rm -rf "$run_dir/logs"

    # 4. Rename the run directory.
    mv "$run_dir" "$dest"
    echo "[sweep] done: $dest  (was job $run_id, analysis job $analysis_id)"
}

for SEED in "${SEEDS[@]}"; do
    for F in "${F_VALUES[@]}"; do
        for RATE in "${RATES[@]}"; do
            run_one optibrb "$F" "$RATE" "$SEED" \
                --initial-reputation "$INITIAL_REPUTATION" \
                --bootstrapping-threshold 0 \
                --recovery-timeout-ms 500000
            run_one bracha "$F" "$RATE" "$SEED"
        done
    done
done

echo ""
echo "[sweep] all runs complete"
