#!/usr/bin/env bash
# Controller: after each BRB epoch completes, extract data, run the learner,
# and write the next committee file so clients can advance.
#
# Normally run inline by launch.sh on the dedicated controller node (the
# job's batch host — it holds the replica srun parent PIDs needed for the
# SIGUSR1 byz switch). Can also be run manually from the login node:
#   bash das5/run_epochs.sh <log_dir> <committee_dir> <learning_dir> [n] [f]
#       [max_epochs] [seed] [window_size] [drift_detection]
#       [switch_epoch] [switched_byz_type] [byz_node_indices]
#
# Arguments:
#   log_dir           — directory containing node-*.log and node-*_obs.csv files
#   committee_dir     — directory where committee_<epoch>.txt files are read/written
#   learning_dir      — where latency_E.csv / config_E.csv / observations_E/ are written
#   n                 — number of replicas (default: 13)
#   f                 — byzantine fault tolerance (default: 1)
#   max_epochs        — stop after this many epochs; 0 = run forever (default: 50)
#   seed              — RNG seed for the learner (default: 42)
#   window_size       — sliding window of epochs for the learner (default: 10)
#   drift_detection   — pass true/false to --drift_detection (default: false)
#   switch_epoch      — epoch after which to switch fault behavior; -1 = never (default: -1)
#   switched_byz_type — new fault behavior string after the switch (default: none)
#   byz_node_indices        — space-separated faulty replica indices (default: "")
#   bootstrapping_threshold — epoch at which reputation eligibility filter activates (default: 5)

set -euo pipefail

LOG_DIR="${1:?missing log_dir}"
COMMITTEE_DIR="${2:?missing committee_dir}"
LEARNING_DIR="${3:?missing learning_dir}"
N="${4:-13}"
F="${5:-1}"
MAX_EPOCHS="${6:-50}"
SEED="${7:-42}"
WINDOW_SIZE="${8:-10}"
DRIFT_DETECTION="${9:-false}"
SWITCH_EPOCH="${10:--1}"
SWITCHED_BYZ_TYPE="${11:-none}"
BYZ_NODES_STR="${12:-}"
BOOTSTRAPPING_THRESHOLD="${13:-5}"

# Parse space-separated byz node indices into an array.
read -ra BYZ_NODE_INDICES <<< "$BYZ_NODES_STR"

if [ -n "${SLURM_SUBMIT_DIR:-}" ]; then
    ROOT="$SLURM_SUBMIT_DIR"
else
    ROOT="$(cd "$(dirname "$0")/.." && pwd)"
fi
PYTHON="${ROOT}/learning/.env/bin/python3"
SCRIPT="${ROOT}/learning/final_learning.py"

mkdir -p "$LEARNING_DIR"

wait_for_epoch() {
    local epoch=$1
    local poll_interval=1
    echo "[controller] Waiting for all $N replicas to finish epoch $epoch..."
    while true; do
        local ready=0
        for i in $(seq 0 $((N-1))); do
            local obs_csv="$LOG_DIR/node-${i}_obs.csv"
            if [ ! -f "$obs_csv" ]; then continue; fi
            # Field 2 is the epoch column (header: id,epoch,target,...).
            if awk -F',' -v ep="$epoch" \
                'NR>1 && $2==ep {found=1; exit} END {exit !found}' \
                "$obs_csv" 2>/dev/null; then
                ready=$((ready + 1))
            fi
        done
        if [ "$ready" -eq "$N" ]; then
            echo "[controller] All $N replicas reported epoch $epoch."
            return
        fi
        echo "[controller]   $ready/$N ready, sleeping ${poll_interval}s..."
        sleep "$poll_interval"
    done
}

# ---------------------------------------------------------------------------
# extract_observations <epoch> <obs_epoch_dir>
# Writes per-node CSVs (header + epoch-E rows) into obs_epoch_dir/.
# ---------------------------------------------------------------------------
extract_observations() {
    local epoch=$1
    local dest_dir=$2
    mkdir -p "$dest_dir"
    for i in $(seq 0 $((N-1))); do
        local obs_csv="$LOG_DIR/node-${i}_obs.csv"
        local dest="$dest_dir/node-${i}.csv"
        # Keep header (NR==1) plus rows for this epoch ($2==epoch).
        awk -F',' -v ep="$epoch" 'NR==1 || $2==ep' "$obs_csv" > "$dest"
    done
}

extract_latency() {
    local epoch=$1
    local dest=$2
    # Header-only. The per-bid committee-annotated rows fed only the XGBoost
    # performance model (disabled in final_learning.py) and drift detection
    # (off by default); OptiBRB no longer emits the committees= suffix, so
    # there is nothing to extract. The file itself must still exist: it is
    # the epoch-discovery key in learning/utils.py get_epoch_files().
    # Crucially, the old implementation grepped every replica's full log
    # (gigabytes, on the shared NFS) at every epoch boundary while replicas
    # were writing those logs — measured as a ~30x delivery-latency
    # degradation in the epoch after the first boundary (job 204052:
    # epoch 0 avg 1.46 ms, epoch 1 avg 41.91 ms).
    echo "process,broadcast_id,latency_ms,s_send_opt,s_send_rec,s_echo_opt,s_echo_rec,s_q_echo_opt,s_q_echo_rec" > "$dest"
}

# ---------------------------------------------------------------------------
# write_config_csv <committee_file> <epoch> <config_csv>
# Reads the committee line for <epoch> (line index == epoch) from the growing
# per-process committee file and converts the 6-value binary committee string
# into the CSV format expected by final_learning.py's parse_committee().
# ---------------------------------------------------------------------------
write_config_csv() {
    local committee_file=$1
    local epoch=$2
    local config_csv=$3

    # Pull line (epoch+1) (sed is 1-indexed) and strip spaces so IFS split on
    # comma gives clean binary strings.
    local line
    line=$(sed -n "$((epoch + 1))p" "$committee_file" | tr -d ' ')
    IFS=',' read -ra COMM_PARTS <<< "$line"

    if [ "${#COMM_PARTS[@]}" -ne 6 ]; then
        echo "[controller] ERROR: committee file has ${#COMM_PARTS[@]} fields, expected 6" >&2
        exit 1
    fi

    local names=(S_SEND_OPT S_SEND_REC S_ECHO_OPT S_ECHO_REC S_Q_ECHO_OPT S_Q_ECHO_REC)
    {
        for k in 0 1 2 3 4 5; do
            echo "${names[$k]},${COMM_PARTS[$k]}"
        done
    } > "$config_csv"
}

# ---------------------------------------------------------------------------
# switch_byzantine_behavior <new_type>
# Writes a .byz_switch file for each faulty replica and sends SIGUSR1 to
# its srun process (which SLURM forwards to the remote C++ task).
# The C++ process reads the file, updates its byzantine_type, and deletes it.
# ---------------------------------------------------------------------------
switch_byzantine_behavior() {
    local new_type=$1
    echo "[controller] Switching byzantine behavior → '$new_type'"

    if [ ${#BYZ_NODE_INDICES[@]} -eq 0 ]; then
        echo "[controller]   No faulty nodes configured — skipping switch."
        return
    fi

    for idx in "${BYZ_NODE_INDICES[@]}"; do
        local name="node-${idx}"
        local switch_file="$LOG_DIR/${name}.byz_switch"
        local pid_file="$LOG_DIR/${name}.srun_pid"

        # Write the new type before signalling so the handler sees it immediately.
        printf '%s\n' "$new_type" > "$switch_file"

        if [ ! -f "$pid_file" ]; then
            echo "[controller]   WARN: no srun PID file for $name (${pid_file})"
            continue
        fi

        local srun_pid
        srun_pid=$(cat "$pid_file")
        if kill -USR1 "$srun_pid" 2>/dev/null; then
            echo "[controller]   $name (srun_pid=$srun_pid) → $new_type"
        else
            echo "[controller]   WARN: could not signal $name (srun_pid=$srun_pid, process may have exited)"
        fi
    done
}

# ---------------------------------------------------------------------------
# Main loop
# ---------------------------------------------------------------------------
epoch=0
while [ "$MAX_EPOCHS" -eq 0 ] || [ "$epoch" -lt "$MAX_EPOCHS" ]; do
    echo ""
    echo "[controller] ============================================================"
    echo "[controller] Epoch $epoch"
    echo "[controller] ============================================================"

    # 1. Wait for all replicas to complete this epoch.
    wait_for_epoch "$epoch"

    # 2. Extract per-node observation rows for this epoch.
    obs_dir="$LEARNING_DIR/observations_$epoch"
    extract_observations "$epoch" "$obs_dir"
    echo "[controller] Observations written to $obs_dir"

    # 3. Extract latency data from replica logs.
    latency_csv="$LEARNING_DIR/latency_$epoch.csv"
    extract_latency "$epoch" "$latency_csv"
    echo "[controller] Latency CSV written to $latency_csv"

    # 4. Write config CSV from the committee used this epoch (use process 0 as representative).
    committee_file="$COMMITTEE_DIR/committees_p_0.txt"
    config_csv="$LEARNING_DIR/config_$epoch.csv"
    write_config_csv "$committee_file" "$epoch" "$config_csv"
    echo "[controller] Config CSV written to $config_csv"

    # 5. Adaptive fault switch: after epoch SWITCH_EPOCH completes, signal
    #    faulty replicas to change their behavior for subsequent epochs.
    if [ "$SWITCH_EPOCH" -ge 0 ] && [ "$epoch" -eq "$SWITCH_EPOCH" ]; then
        switch_byzantine_behavior "$SWITCHED_BYZ_TYPE"
    fi

    # 6. Run the learner; it writes committee pool files directly to COMMITTEE_DIR.
    echo "[controller] Running final_learning.py..."
    py_output=$(PYTHONPATH="$ROOT" "$PYTHON" "$SCRIPT" \
        --learning_dir "$LEARNING_DIR" \
        --committee_dir "$COMMITTEE_DIR" \
        --n "$N" \
        --f "$F" \
        --window_size "$WINDOW_SIZE" \
        --seed "$SEED" \
        --drift_detection "$DRIFT_DETECTION" \
        --bootstrapping_threshold "$BOOTSTRAPPING_THRESHOLD" \
        2>&1) || { echo "$py_output"; echo "[controller] ERROR: final_learning.py failed (exit $?)." >&2; exit 1; }
    echo "$py_output"

    epoch=$((epoch + 1))
done

echo ""
echo "[controller] Done after $MAX_EPOCHS epochs."
