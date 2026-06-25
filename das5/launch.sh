#!/bin/bash
# Submit with: bash das5/submit.sh [options]
# Or directly (uses all defaults): sbatch das5/launch.sh
# Or for a quick interactive test: srun -N 26 --ntasks-per-node=1 --pty bash
# then run this script directly (SLURM_NODELIST will be set).
#
# SLURM will kill everything when the job ends — no separate kill step needed.
# Logs land in $LOG_DIR (shared NFS, readable from the login node).

#SBATCH --ntasks-per-node=1
#SBATCH --output=%j_optibrb.out
# -N and --time are overridden by submit.sh; these are fallback defaults for
# direct sbatch invocation (n=13 -> 2*13=26 nodes).
#SBATCH -N 26
#SBATCH --time=00:30:00
# Default resource limits (per node). Replica srun steps override these to
# 2 CPU / 2 GB; client srun steps use 1 CPU / 1 GB.
#SBATCH --cpus-per-task=2
#SBATCH --mem=2G

set -euo pipefail

# ---------------------------------------------------------------------------
# Configuration — all values read from environment (set by submit.sh) with
# hardcoded fallbacks for direct sbatch invocation.
# ---------------------------------------------------------------------------
N="${OPTIBRB_N:-13}"               # number of replicas (= number of clients)
F="${OPTIBRB_F:-3}"
PORT=7000
CLIENT_PORT=7100
MODE=3                             # OptiBRB
NUM_MESSAGES=3                     # messages each client sends per epoch
RUN_CONSENSUS=0

# Compute per-client broadcast interval from desired total rate M (msgs/s).
# Each of the N clients sends M/N msgs/s → interval = N*1000/M ms.
# If DESIRED_RATE is 0 or unset, fall back to 1 msg/s per client (1000 ms).
DESIRED_RATE="${OPTIBRB_DESIRED_RATE:-0}"
if (( DESIRED_RATE > 0 )); then
    BROADCAST_INTERVAL_MS=$(( N * 1000 / DESIRED_RATE ))
    if (( BROADCAST_INTERVAL_MS < 1 )); then BROADCAST_INTERVAL_MS=1; fi
else
    BROADCAST_INTERVAL_MS=1000
fi
MAX_EPOCHS="${OPTIBRB_MAX_EPOCHS:-30}"   # 0 = unlimited

# K = messages delivered per epoch = NUM_MESSAGES * N_CLIENTS.
# With one client per replica, K = NUM_MESSAGES * N.
TRIGGER_THRESHOLD=500

# Learner hyperparameters.
SEED="${OPTIBRB_SEED:-0}"
WINDOW_SIZE="${OPTIBRB_WINDOW_SIZE:-20}"
DRIFT_DETECTION="${OPTIBRB_DRIFT_DETECTION:-true}"

# Per-node Byzantine configuration.
# BYZANTINE_NODE_INDICES: space-separated replica indices that are faulty.
# BYZANTINE_TYPE: fault type applied to all faulty nodes.
IFS=',' read -ra BYZANTINE_NODE_INDICES <<< "${OPTIBRB_BYZ_NODES:-1,2,3}"
BYZANTINE_TYPE="${OPTIBRB_BYZ_TYPE:-silent}"

# Adaptive fault switch: at epoch SWITCH_EPOCH the faulty nodes switch to
# SWITCHED_BYZ_TYPE.  Set SWITCH_EPOCH=-1 to disable (static faults).
SWITCH_EPOCH="${OPTIBRB_SWITCH_EPOCH:--1}"
SWITCHED_BYZ_TYPE="${OPTIBRB_SWITCHED_BYZ_TYPE:-none}"

# Baseline outgoing-message delay for all nodes (ms). 0 = no artificial delay.
# Byzantine slow:NNN nodes use NNN from their type string instead.
DELAY_MS="${OPTIBRB_DELAY_MS:-0}"

# $SLURM_SUBMIT_DIR is the directory where sbatch was called from.
# Fall back to dirname-of-script for interactive (srun --pty bash) use.
if [ -n "${SLURM_SUBMIT_DIR:-}" ]; then
    ROOT="$SLURM_SUBMIT_DIR"
else
    ROOT="$(cd "$(dirname "$0")/.." && pwd)"
fi
BINARY="$ROOT/build/main"
DEPS_PREFIX="${DEPS_PREFIX:-$HOME/optibrb_deps}"
JOB_TAG="${SLURM_JOB_ID:-$(date +%Y%m%d_%H%M%S)}"
RUN_DIR="$ROOT/das5_runs/$JOB_TAG"
LOG_DIR="$RUN_DIR/logs"
COMMITTEE_DIR="$RUN_DIR/committee"

RUNTIME_LD="$DEPS_PREFIX/salticidae/lib:$ROOT/libhotstuff:$ROOT/libhotstuff/secp256k1/.libs"
if [ -d "$DEPS_PREFIX/libuv/lib" ]; then
    RUNTIME_LD="$DEPS_PREFIX/libuv/lib:$RUNTIME_LD"
fi

module load prun 2>/dev/null || true

# ---------------------------------------------------------------------------
# Resolve node hostnames from SLURM
# ---------------------------------------------------------------------------
if [ -z "${SLURM_NODELIST:-}" ]; then
    echo "ERROR: SLURM_NODELIST is not set."
    echo "  Submit with:  bash das5/submit.sh [options]"
    echo "  Or get an interactive allocation first:"
    echo "    srun -N $((N * 2)) --ntasks-per-node=1 --pty bash"
    echo "  then run this script."
    exit 1
fi

mapfile -t HOSTS < <(scontrol show hostnames "$SLURM_NODELIST")

if [ "${#HOSTS[@]}" -lt $((N * 2)) ]; then
    echo "ERROR: need $((N * 2)) nodes (${N} replicas + ${N} clients), SLURM gave ${#HOSTS[@]}: ${HOSTS[*]}"
    exit 1
fi

REPLICA_HOSTS=("${HOSTS[@]:0:$N}")
CLIENT_HOSTS=("${HOSTS[@]:$N:$N}")

# ---------------------------------------------------------------------------
# Sanity checks
# ---------------------------------------------------------------------------
if [ ! -x "$BINARY" ]; then
    echo "ERROR: binary not found: $BINARY"
    echo "  Run: bash das5/build.sh"
    exit 1
fi

mkdir -p "$LOG_DIR" "$COMMITTEE_DIR"
mv "$ROOT/${SLURM_JOB_ID:-}_optibrb.out" "$RUN_DIR/" 2>/dev/null || true

echo "=== OptiBRB DAS5 launch ==="
echo "Job ID      : ${SLURM_JOB_ID:-n/a}"
echo "Run dir     : $RUN_DIR"
echo "N           : $N  F=$F"
echo "Byz nodes   : [${BYZANTINE_NODE_INDICES[*]}]  type=$BYZANTINE_TYPE"
echo "Rate        : desired=${DESIRED_RATE} msg/s total → ${BROADCAST_INTERVAL_MS} ms/msg per client"
if (( SWITCH_EPOCH >= 0 )); then
    echo "Adaptive    : switch at epoch $SWITCH_EPOCH → $SWITCHED_BYZ_TYPE"
fi
echo "Replicas    : ${REPLICA_HOSTS[*]}"
echo "Clients     : ${CLIENT_HOSTS[*]}"
echo ""

# ---------------------------------------------------------------------------
# Node name arrays
# ---------------------------------------------------------------------------
declare -a REPLICA_NAMES CLIENT_NAMES
for i in $(seq 0 $((N-1))); do
    REPLICA_NAMES[$i]="node-$i"
    CLIENT_NAMES[$i]="client-$i"
done

# ---------------------------------------------------------------------------
# Generate the initial committee (epoch 0) and write it to committee_0.txt.
# ---------------------------------------------------------------------------
COMMITTEE_0=$(python3 - <<PYEOF
import math, sys
N, F = $N, $F
Q = math.ceil((N + F + 1) / 2)
opt = rec = echo_opt = echo_rec = qecho_opt = qecho_rec = 0
for i in range(N):
    if i < Q:
        opt    |= (1 << (63 - i))
        rec    |= (1 << (63 - i))
    if i < F + 1:
        echo_opt  |= (1 << (63 - i))
        echo_rec  |= (1 << (63 - i))
    if i < 2 * F + 1:
        qecho_opt |= (1 << (63 - i))
        qecho_rec |= (1 << (63 - i))
    if Q <= i < Q + F:
        rec      |= (1 << (63 - i))
        echo_rec |= (1 << (63 - i))
        qecho_rec|= (1 << (63 - i))
print(f'{opt:064b}, {rec:064b}, {echo_opt:064b}, {echo_rec:064b}, {qecho_opt:064b}, {qecho_rec:064b}')
PYEOF
)
# One growing file per process: line index == epoch (line 0 = epoch 0).
# Clients re-read this always-existing file each poll, which avoids the NFS
# negative-lookup caching that previously stalled epoch advances ~30s.
for i in $(seq 0 $((N-1))); do
    echo "$COMMITTEE_0" > "$COMMITTEE_DIR/committees_p_${i}.txt"
done
echo "Initial per-process committee files written (committees_p_*.txt)."
echo ""

# ---------------------------------------------------------------------------
# Helper: return 0 if replica index $1 is in BYZANTINE_NODE_INDICES.
# ---------------------------------------------------------------------------
is_byzantine() {
    local idx=$1
    for byz in "${BYZANTINE_NODE_INDICES[@]}"; do
        [ "$idx" -eq "$byz" ] && return 0
    done
    return 1
}

# ---------------------------------------------------------------------------
# Launch replicas (nodes 0..N-1)
# Each replica receives all other replica addresses, then all client addresses.
# Srun PIDs are saved so run_epochs.sh can deliver SIGUSR1 for behavior switches.
# ---------------------------------------------------------------------------
declare -A REPLICA_SRUN_PIDS

for i in $(seq 0 $((N-1))); do
    HOST="${REPLICA_HOSTS[$i]}"
    NAME="${REPLICA_NAMES[$i]}"

    if is_byzantine "$i"; then
        NODE_BYZ_TYPE="$BYZANTINE_TYPE"
    else
        NODE_BYZ_TYPE="none"
    fi

    REPLICA_PEERS=""
    for j in $(seq 0 $((N-1))); do
        if [ "$j" -ne "$i" ]; then
            REPLICA_PEERS="$REPLICA_PEERS ${REPLICA_NAMES[$j]},${REPLICA_HOSTS[$j]}:$PORT"
        fi
    done

    CLIENT_PEERS=""
    for j in $(seq 0 $((N-1))); do
        CLIENT_PEERS="$CLIENT_PEERS ${CLIENT_NAMES[$j]},${CLIENT_HOSTS[$j]}:$CLIENT_PORT"
    done

    srun \
        --nodes=1 --ntasks=1 --nodelist="$HOST" --exclusive \
        --cpus-per-task=2 --mem=2G \
        --chdir="$LOG_DIR" \
        env LD_LIBRARY_PATH="$RUNTIME_LD:${LD_LIBRARY_PATH:-}" \
        "$BINARY" "$NAME" "$MODE" "$NODE_BYZ_TYPE" "$HOST" "$PORT" \
        "$F" "$NUM_MESSAGES" none "$RUN_CONSENSUS" \
        "$BROADCAST_INTERVAL_MS" "$TRIGGER_THRESHOLD" "$DELAY_MS" "$((N-1))" $REPLICA_PEERS $CLIENT_PEERS \
        > "$LOG_DIR/$NAME.log" 2>&1 &

    REPLICA_SRUN_PIDS[$i]=$!
    # Write srun PID so run_epochs.sh can signal this process.
    echo "${REPLICA_SRUN_PIDS[$i]}" > "$LOG_DIR/$NAME.srun_pid"
    # Write hostname so run_epochs.sh has full context for diagnostics.
    echo "$HOST" > "$LOG_DIR/$NAME.host"

    echo "  [replica] $NAME ($NODE_BYZ_TYPE) → $HOST (srun_pid=${REPLICA_SRUN_PIDS[$i]})"
done

# ---------------------------------------------------------------------------
# Launch clients (nodes N..2N-1)
# Each client receives all replica addresses.
# committee arg is the directory path for epoch-polling mode.
# ---------------------------------------------------------------------------
for i in $(seq 0 $((N-1))); do
    HOST="${CLIENT_HOSTS[$i]}"
    NAME="${CLIENT_NAMES[$i]}"

    REPLICA_PEERS=""
    for j in $(seq 0 $((N-1))); do
        REPLICA_PEERS="$REPLICA_PEERS ${REPLICA_NAMES[$j]},${REPLICA_HOSTS[$j]}:$PORT"
    done

    srun \
        --nodes=1 --ntasks=1 --nodelist="$HOST" --exclusive \
        --cpus-per-task=1 --mem=1G \
        env LD_LIBRARY_PATH="$RUNTIME_LD:${LD_LIBRARY_PATH:-}" \
        "$BINARY" "$NAME" 4 none "$HOST" "$CLIENT_PORT" \
        "$F" "$NUM_MESSAGES" "$COMMITTEE_DIR" 0 \
        "$BROADCAST_INTERVAL_MS" "$TRIGGER_THRESHOLD" 0 "$N" $REPLICA_PEERS \
        > "$LOG_DIR/$NAME.log" 2>&1 &

    echo "  [client]  $NAME → $HOST"
done

echo ""
echo "All $((N * 2)) processes launched (${N} replicas + ${N} clients)."
echo "Run dir          : $RUN_DIR"
echo "Tail replica logs: tail -f $LOG_DIR/node-0.log"
echo "Tail client logs : tail -f $LOG_DIR/client-0.log"
echo "Cancel job: scancel ${SLURM_JOB_ID:-<jobid>}"
echo ""

# ---------------------------------------------------------------------------
# Run the learning controller inline — drives the epoch loop until MAX_EPOCHS.
# ---------------------------------------------------------------------------
LEARNING_DIR="$RUN_DIR/learning"

bash "$ROOT/das5/run_epochs.sh" \
    "$LOG_DIR" "$COMMITTEE_DIR" "$LEARNING_DIR" \
    "$N" "$F" "$MAX_EPOCHS" "$SEED" "$WINDOW_SIZE" "$DRIFT_DETECTION" \
    "$SWITCH_EPOCH" "$SWITCHED_BYZ_TYPE" "${BYZANTINE_NODE_INDICES[*]}"

# Controller finished — kill replicas and clients then let SLURM clean up.
kill $(jobs -p) 2>/dev/null || true
wait
