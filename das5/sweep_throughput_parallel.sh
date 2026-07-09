#!/usr/bin/env bash
# Throughput sweep, parallel variant: run the same grid as sweep_throughput.sh
# (seed x f x rate x {optibrb, bracha, bonomi}) but keep up to MAX_PARALLEL experiments
# in flight at once. Each experiment still goes through the full pipeline
# (submit, wait, analyze, drop logs, rename to
# das5_runs/<protocol>_<rate>_13_<f>_seed_<seed>) independently.
#
# Note each experiment job asks SLURM for 2*N+1 nodes, so with MAX_PARALLEL=3
# and N=13 the sweep can request up to 81 nodes; jobs that don't fit simply
# wait in the SLURM queue, which caps the effective overlap at whatever the
# cluster can hold.
#
# Start it from the login node under nohup/tmux:
#   nohup bash das5/sweep_throughput_parallel.sh > sweep_parallel.log 2>&1 &
set -euo pipefail

cd "$(dirname "$0")/.."

N=13
MAX_PARALLEL=1
F_VALUES=(1 2 4)
RATES=(10000 20000 30000 35000 40000)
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

    # 3. Drop the raw logs and learning data (the analysis output is what we keep).
    rm -rf "$run_dir/logs" "$run_dir/learning"

    # 4. Rename the run directory.
    mv "$run_dir" "$dest"
    echo "[sweep] done: $dest  (was job $run_id, analysis job $analysis_id)"
}

FAILED=0

# Launch one experiment in the background, prefixing its output with a tag so
# the interleaved log stays readable. A failure inside run_one (`exit 1` in
# its background subshell) surfaces through the pipeline status thanks to
# pipefail, and is picked up by throttle/drain below.
launch_one() {
    local protocol=$1 f=$2 rate=$3 seed=$4
    local tag="${protocol}_r${rate}_f${f}_s${seed}"
    run_one "$@" 2>&1 | sed -u "s/^/[$tag] /" &
}

# Block while MAX_PARALLEL runs are in flight; record any failure.
throttle() {
    while (( $(jobs -rp | wc -l) >= MAX_PARALLEL )); do
        if ! wait -n; then
            FAILED=1
            return 0
        fi
    done
}

# Wait for every remaining background run; record any failure.
drain() {
    local pid
    for pid in $(jobs -p); do
        if ! wait "$pid"; then
            FAILED=1
        fi
    done
}

for SEED in "${SEEDS[@]}"; do
    for F in "${F_VALUES[@]}"; do
        RATES_FOR_F=("${RATES[@]}")
        if [[ "$F" == "1" ]]; then
            RATES_FOR_F+=(45000 50000 60000 70000)
        elif [[ "$F" == "2" ]]; then
            RATES_FOR_F+=(45000 50000)
        fi
        for RATE in "${RATES_FOR_F[@]}"; do
            throttle
            if (( FAILED )); then break 3; fi
            launch_one optibrb "$F" "$RATE" "$SEED" \
                --initial-reputation "$INITIAL_REPUTATION" \
                --bootstrapping-threshold 0 \
                --recovery-timeout-ms 500000

            # throttle
            # if (( FAILED )); then break 3; fi
            # launch_one bracha "$F" "$RATE" "$SEED"

            # throttle
            # if (( FAILED )); then break 3; fi
            # launch_one bonomi "$F" "$RATE" "$SEED"
        done
    done
done

drain

if (( FAILED )); then
    echo "[sweep] ERROR: a run failed; stopped launching new runs and waited" \
         "for the in-flight ones to finish" >&2
    exit 1
fi

echo ""
echo "[sweep] all runs complete"
