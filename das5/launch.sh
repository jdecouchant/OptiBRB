#!/bin/bash
# Submit with: bash das5/submit.sh [options]
# Or directly (uses all defaults): sbatch das5/launch.sh
# Or for a quick interactive test: srun -N 27 --ntasks-per-node=1 --pty bash
# then run this script directly (SLURM_NODELIST will be set).
#
# SLURM will kill everything when the job ends — no separate kill step needed.
# Logs land in $LOG_DIR (shared NFS, readable from the login node).

#SBATCH --ntasks-per-node=1
#SBATCH --output=%j_optibrb.out
# -N and --time are overridden by submit.sh; these are fallback defaults for
# direct sbatch invocation (n=13 -> 2*13+1=27 nodes: 1 controller + 13 replicas
# + 13 clients).
#SBATCH -N 27
#SBATCH --time=00:30:00
# Default resource limits (per node). Replica srun steps use 5 CPU / 12 GB;
# client srun steps use 1 CPU / 1 GB.  Job-level alloc must be >= replica max.
# 5 CPUs because a replica runs 4 busy threads with observations enabled
# (salticidae event loop, salticidae net worker, quill logger backend, epoch
# observation worker) — on the old 3-CPU allocation the epoch worker's
# post-boundary aggregation preempted the event loop for ~10 s per boundary
# (measured job 204054: 27-110 ms avg delivery latency in that window vs
# 1.2-1.9 ms for the rest of the epoch).
#SBATCH --cpus-per-task=5
#SBATCH --mem=12G

set -euo pipefail

# ---------------------------------------------------------------------------
# Configuration — all values read from environment (set by submit.sh) with
# hardcoded fallbacks for direct sbatch invocation.
# ---------------------------------------------------------------------------
N="${OPTIBRB_N:-13}"               # number of replicas (= number of clients)
F="${OPTIBRB_F:-3}"
PORT=7000
CLIENT_PORT=7100
PROTOCOL="${OPTIBRB_PROTOCOL:-optibrb}"
case "$PROTOCOL" in
    optibrb) MODE=3 ;;
    bracha)  MODE=1 ;;
    bonomi)  MODE=5 ;;
    *) echo "ERROR: unknown protocol '$PROTOCOL'"; exit 1 ;;
esac
NUM_MESSAGES=3                     # messages each client sends per epoch (optibrb) / normal test (bracha)
RUN_CONSENSUS=0

# Compute per-client broadcast interval from desired total rate M (msgs/s).
# Each of the N clients sends M/N msgs/s → interval = N*1000/M ms.
# Fractional ms (client parses with atof): integer division used to quantize
# the actual rate to N*1000/floor(N*1000/M), e.g. n=13 --desired-rate 5000
# really injected 6500 msg/s and 10000/12500 both collapsed to 13000.
# If DESIRED_RATE is 0 or unset, fall back to 1 msg/s per client (1000 ms).
DESIRED_RATE="${OPTIBRB_DESIRED_RATE:-0}"
if (( DESIRED_RATE > 0 )); then
    BROADCAST_INTERVAL_MS=$(awk -v n="$N" -v m="$DESIRED_RATE" 'BEGIN { printf "%.4f", n * 1000 / m }')
else
    BROADCAST_INTERVAL_MS=1000
fi

# Client send_duration argument (argv[9] repurposed for mode=4):
#   -1 = throughput continuous (send at BROADCAST_INTERVAL_MS until SLURM kills)
#    0 = normal test (NUM_MESSAGES at 1 msg/s)
if (( DESIRED_RATE > 0 )); then
    CLIENT_SEND_DURATION=-1
else
    CLIENT_SEND_DURATION=0
fi
MAX_EPOCHS="${OPTIBRB_MAX_EPOCHS:-30}"   # 0 = unlimited

# K = messages delivered per epoch = NUM_MESSAGES * N_CLIENTS.
# With one client per replica, K = NUM_MESSAGES * N.
if (( DESIRED_RATE > 0 )); then
    TRIGGER_THRESHOLD=$(( 10 * DESIRED_RATE ))
else
    TRIGGER_THRESHOLD=10
fi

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

# Recovery timeout for OptiBRB replicas (milliseconds). 10% of this value is
# used as the sweep interval for the timeout queue.
RECOVERY_TIMEOUT_MS="${OPTIBRB_RECOVERY_TIMEOUT_MS:-5000}"

# $SLURM_SUBMIT_DIR is the directory where sbatch was called from.
# Fall back to dirname-of-script for interactive (srun --pty bash) use.
if [ -n "${SLURM_SUBMIT_DIR:-}" ]; then
    ROOT="$SLURM_SUBMIT_DIR"
else
    ROOT="$(cd "$(dirname "$0")/.." && pwd)"
fi
BINARY="${OPTIBRB_BINARY:-$ROOT/build/main}"
DEPS_PREFIX="${DEPS_PREFIX:-$HOME/optibrb_deps}"
JOB_TAG="${SLURM_JOB_ID:-$(date +%Y%m%d_%H%M%S)}"
RUN_DIR="$ROOT/das5_runs/$JOB_TAG"
LOG_DIR="$RUN_DIR/logs"
COMMITTEE_DIR="$RUN_DIR/committee"
LEARNING_DIR="$RUN_DIR/learning"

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
    echo "    srun -N $((N * 2 + 1)) --ntasks-per-node=1 --pty bash"
    echo "  then run this script."
    exit 1
fi

mapfile -t HOSTS < <(scontrol show hostnames "$SLURM_NODELIST")

# Co-location (packing): RPH replicas share one host, CPH clients share one
# host. Default 1/1 = the original one-process-per-node layout. Co-located
# processes get distinct ports (PORT+k, CLIENT_PORT+k).
RPH="${OPTIBRB_REPLICAS_PER_HOST:-1}"
CPH="${OPTIBRB_CLIENTS_PER_HOST:-1}"
REPLICA_CPUS="${OPTIBRB_REPLICA_CPUS:-5}"
REPLICA_MEM="${OPTIBRB_REPLICA_MEM:-12G}"
NR_HOSTS=$(( (N + RPH - 1) / RPH ))
NC_HOSTS=$(( (N + CPH - 1) / CPH ))
NODES_REQ=$(( 1 + NR_HOSTS + NC_HOSTS ))

if [ "${#HOSTS[@]}" -lt "$NODES_REQ" ]; then
    echo "ERROR: need $NODES_REQ nodes (1 controller + ${NR_HOSTS} replica hosts + ${NC_HOSTS} client hosts), SLURM gave ${#HOSTS[@]}: ${HOSTS[*]}"
    exit 1
fi

# SLURM runs this batch script on the FIRST allocated node, so HOSTS[0] is
# dedicated to the controller (epoch loop, log scraping, learner) and no
# replica or client is placed on it — otherwise the controller competes with
# replica node-0 for its 3 CPUs and page cache.
CONTROLLER_HOST="${HOSTS[0]}"
declare -a REPLICA_HOSTS REPLICA_PORTS CLIENT_HOSTS CLIENT_PORTS
for i in $(seq 0 $((N-1))); do
    REPLICA_HOSTS[$i]="${HOSTS[$(( 1 + i / RPH ))]}"
    REPLICA_PORTS[$i]=$(( PORT + i % RPH ))
    CLIENT_HOSTS[$i]="${HOSTS[$(( 1 + NR_HOSTS + i / CPH ))]}"
    CLIENT_PORTS[$i]=$(( CLIENT_PORT + i % CPH ))
done

# Network used by the protocol: eth (1 Gb/s Ethernet, hostname) or ib (IPoIB
# on the 56 Gb/s FDR InfiniBand, 10.149.0.<node number>). srun still targets
# hostnames; only the addresses given to the binaries change.
NET="${OPTIBRB_NET:-eth}"
addr_of() {
    if [ "$NET" = "ib" ]; then
        local num="${1//[!0-9]/}"
        echo "10.149.0.$((10#$num))"
    else
        echo "$1"
    fi
}
declare -a REPLICA_ADDRS CLIENT_ADDRS
for i in $(seq 0 $((N-1))); do
    REPLICA_ADDRS[$i]=$(addr_of "${REPLICA_HOSTS[$i]}")
    CLIENT_ADDRS[$i]=$(addr_of "${CLIENT_HOSTS[$i]}")
done

# Host-level /proc/net/dev counters: sample only once per host (first
# process placed there), otherwise packed runs would double-count bytes.
# NB: traffic between co-located replicas goes over 'lo', which
# analyze_bytes.py ignores — bytes from packed runs are lower bounds.
net_wrap() {  # net_wrap <slot-index-on-host> <csv>
    if [ "$1" -eq 0 ]; then echo bash "$ROOT/das5/net_sample.sh" "$2"; fi
}

# ---------------------------------------------------------------------------
# Sanity checks
# ---------------------------------------------------------------------------
if [ ! -x "$BINARY" ]; then
    echo "ERROR: binary not found: $BINARY"
    echo "  Run: bash das5/build.sh"
    exit 1
fi

mkdir -p "$LOG_DIR" "$COMMITTEE_DIR" "$LEARNING_DIR"

# Local-log mode (OPTIBRB_RUN_S > 0): replica/client stdout logs go to this
# node's /local disk (srun forwards them here), symlinked from $LOG_DIR so
# run_epochs.sh is unchanged. After OPTIBRB_RUN_S seconds the launcher stops
# everything, analyzes on this node and keeps only the results on NFS: raw
# logs of high-rate runs (tens of GB) never touch the NFS quota.
RUN_S="${OPTIBRB_RUN_S:-0}"
if (( RUN_S > 0 )); then
    LOCAL_LOG_DIR="/local/$USER/optibrb_${JOB_TAG}"
    mkdir -p "$LOCAL_LOG_DIR"
    OUT_DIR="$LOCAL_LOG_DIR"
else
    OUT_DIR="$LOG_DIR"
fi
# Compact committee mode (OPTIBRB_COMPACT_COMMITTEES=1): replicas resolve
# (epoch, index) references against the clients' published pools here.
export OPTIBRB_COMMITTEE_DIR="$COMMITTEE_DIR"
mv "$ROOT/${SLURM_JOB_ID:-}_optibrb.out" "$RUN_DIR/" 2>/dev/null || true

# For Bracha, pre-compute the all-processes committee string (s_send_opt = all
# N processes; remaining 5 fields are zero — Bracha ignores them). This is
# passed directly to clients so they send to all replicas without epoch polling.
if [ "$PROTOCOL" = "bracha" ]; then
    BRACHA_COMMITTEE=$(python3 - <<PYEOF
N = $N
all_proc = format(((1 << N) - 1) << (64 - N), '064b')
zeros    = '0' * 64
print(f'{all_proc},{zeros},{zeros},{zeros},{zeros},{zeros}')
PYEOF
)
fi

echo "=== DAS5 launch (protocol=$PROTOCOL) ==="
echo "Job ID      : ${SLURM_JOB_ID:-n/a}"
echo "Run dir     : $RUN_DIR"
echo "N           : $N  F=$F"
echo "Byz nodes   : [${BYZANTINE_NODE_INDICES[*]}]  type=$BYZANTINE_TYPE"
echo "Victims     : ${OPTIBRB_VICTIMS:-${OPTIBRB_VICTIM_SETS:--}}"
echo "Rate        : desired=${DESIRED_RATE} msg/s total → ${BROADCAST_INTERVAL_MS} ms/msg per client"
echo "Config      : max_epochs=${MAX_EPOCHS} seed=${SEED} window=${WINDOW_SIZE} drift=${DRIFT_DETECTION} bootstrapping_threshold=${OPTIBRB_BOOTSTRAPPING_THRESHOLD:-5} recovery_timeout_ms=${RECOVERY_TIMEOUT_MS} trigger_threshold=${TRIGGER_THRESHOLD} delay_ms=${DELAY_MS}"
if (( SWITCH_EPOCH >= 0 )); then
    echo "Adaptive    : switch at epoch $SWITCH_EPOCH → $SWITCHED_BYZ_TYPE"
fi
echo "Network     : $NET  packing: ${RPH} replicas/host, ${CPH} clients/host (${REPLICA_CPUS} CPU, ${REPLICA_MEM} per replica)"
echo "Controller  : $CONTROLLER_HOST (batch host, no replica/client)"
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
PYTHON="${ROOT}/learning/.env/bin/python3"
SCRIPT="${ROOT}/learning/final_learning.py"
INITIAL_REPUTATION="${OPTIBRB_INITIAL_REPUTATION:-}"
BOOTSTRAPPING_THRESHOLD="${OPTIBRB_BOOTSTRAPPING_THRESHOLD:-5}"

EPOCH0_EXTRA_ARGS=()
if [[ -n "$INITIAL_REPUTATION" ]]; then
    EPOCH0_EXTRA_ARGS+=(--initial_reputation "$INITIAL_REPUTATION")
fi

epoch0_output=$(PYTHONPATH="$ROOT" "$PYTHON" "$SCRIPT" \
    --learning_dir "$LEARNING_DIR" \
    --committee_dir "$COMMITTEE_DIR" \
    --n "$N" --f "$F" --seed "$SEED" \
    --bootstrapping_threshold "$BOOTSTRAPPING_THRESHOLD" \
    --first_epoch "${EPOCH0_EXTRA_ARGS[@]}" 2>&1) || { echo "$epoch0_output"; echo "ERROR: final_learning.py --first_epoch failed." >&2; exit 1; }
echo "$epoch0_output"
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
            REPLICA_PEERS="$REPLICA_PEERS ${REPLICA_NAMES[$j]},${REPLICA_ADDRS[$j]}:${REPLICA_PORTS[$j]}"
        fi
    done

    CLIENT_PEERS=""
    for j in $(seq 0 $((N-1))); do
        CLIENT_PEERS="$CLIENT_PEERS ${CLIENT_NAMES[$j]},${CLIENT_ADDRS[$j]}:${CLIENT_PORTS[$j]}"
    done

    : > "$OUT_DIR/$NAME.log"   # create now: the backgrounded redirect below opens it asynchronously
    srun \
        --nodes=1 --ntasks=1 --nodelist="$HOST" --exclusive \
        --cpus-per-task="$REPLICA_CPUS" --mem="$REPLICA_MEM" \
        --chdir="$LOG_DIR" \
        env LD_LIBRARY_PATH="$RUNTIME_LD:${LD_LIBRARY_PATH:-}" \
        $(net_wrap $(( i % RPH )) "$LOG_DIR/${NAME}_net.csv") \
        "$BINARY" "$NAME" "$MODE" "$NODE_BYZ_TYPE" "${REPLICA_ADDRS[$i]}" "${REPLICA_PORTS[$i]}" \
        "$F" "$NUM_MESSAGES" none "$RUN_CONSENSUS" \
        "$BROADCAST_INTERVAL_MS" "$TRIGGER_THRESHOLD" "$DELAY_MS" "$RECOVERY_TIMEOUT_MS" "$((N-1))" $REPLICA_PEERS $CLIENT_PEERS \
        > "$OUT_DIR/$NAME.log" 2>&1 &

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
#
# argv[8] (committee arg):
#   optibrb → directory path for epoch-polling mode
#   bracha  → all-processes committee string (fixed, no epoch polling)
#   bonomi  → "bonomi" sentinel: the client derives the Q+f ring committee
#             from its own id (no epoch polling, no recovery sends)
#
# argv[9] (send_duration_s, repurposed for mode=4):
#   -1 → continuous throughput send (SLURM wall-clock terminates)
#    0 → normal test (NUM_MESSAGES messages at 1 msg/s)
# ---------------------------------------------------------------------------
if [ "$PROTOCOL" = "optibrb" ]; then
    CLIENT_COMMITTEE_ARG="$COMMITTEE_DIR"
elif [ "$PROTOCOL" = "bonomi" ]; then
    CLIENT_COMMITTEE_ARG="bonomi"
else
    CLIENT_COMMITTEE_ARG="$BRACHA_COMMITTEE"
fi

for i in $(seq 0 $((N-1))); do
    HOST="${CLIENT_HOSTS[$i]}"
    NAME="${CLIENT_NAMES[$i]}"

    REPLICA_PEERS=""
    for j in $(seq 0 $((N-1))); do
        REPLICA_PEERS="$REPLICA_PEERS ${REPLICA_NAMES[$j]},${REPLICA_ADDRS[$j]}:${REPLICA_PORTS[$j]}"
    done

    : > "$OUT_DIR/$NAME.log"   # create now: the backgrounded redirect below opens it asynchronously
    srun \
        --nodes=1 --ntasks=1 --nodelist="$HOST" --exclusive \
        --cpus-per-task=1 --mem=1G \
        env LD_LIBRARY_PATH="$RUNTIME_LD:${LD_LIBRARY_PATH:-}" \
        $(net_wrap $(( i % CPH )) "$LOG_DIR/${NAME}_net.csv") \
        "$BINARY" "$NAME" 4 none "${CLIENT_ADDRS[$i]}" "${CLIENT_PORTS[$i]}" \
        "$F" "$NUM_MESSAGES" "$CLIENT_COMMITTEE_ARG" "$CLIENT_SEND_DURATION" \
        "$BROADCAST_INTERVAL_MS" "$TRIGGER_THRESHOLD" 0 "$RECOVERY_TIMEOUT_MS" "$N" $REPLICA_PEERS \
        > "$OUT_DIR/$NAME.log" 2>&1 &
    CLIENT_SRUN_PIDS[$i]=$!

    echo "  [client]  $NAME → $HOST:${CLIENT_PORTS[$i]}"
done

echo ""
echo "All $((N * 2)) processes launched (${N} replicas + ${N} clients); controller on $CONTROLLER_HOST."
echo "Run dir          : $RUN_DIR"
echo "Tail replica logs: tail -f $LOG_DIR/node-0.log"
echo "Tail client logs : tail -f $LOG_DIR/client-0.log"
echo "Cancel job: scancel ${SLURM_JOB_ID:-<jobid>}"
echo ""

# ---------------------------------------------------------------------------
# Drive the experiment to completion.
#
# OptiBRB: run the learning controller inline — drives the epoch loop until
#          MAX_EPOCHS, then kills replicas/clients and lets SLURM clean up.
#
# Bracha:  no epochs, no learning — just wait. SLURM wall-clock (--time)
#          terminates the job. All latency/throughput data is in the logs.
# ---------------------------------------------------------------------------
if (( RUN_S > 0 )); then
    # Link by name, not by glob: a glob taken right after launching can miss
    # logs whose files did not exist yet (the last client's, in most runs).
    for name in "${REPLICA_NAMES[@]}" "${CLIENT_NAMES[@]}"; do
        ln -sf "$LOCAL_LOG_DIR/$name.log" "$LOG_DIR/$name.log"
    done
fi

# Stop clients first and give replicas DRAIN_S seconds to deliver what is in
# flight, so "message loss" in the analysis means messages that were never
# delivered, not the backlog at the moment everything was killed. Throughput
# only counts deliveries while clients were sending, so it is unaffected.
DRAIN_S="${OPTIBRB_DRAIN_S:-10}"
stop_with_drain() {
    echo "[launch] stopping clients, draining replicas for ${DRAIN_S}s"
    kill "${CLIENT_SRUN_PIDS[@]}" 2>/dev/null || true
    sleep "$DRAIN_S"
    kill $(jobs -p) 2>/dev/null || true
    wait 2>/dev/null || true
}

if (( RUN_S > 0 )); then
    # Health snapshot for the sweep (which cannot read this node's /local).
    ( sleep "${OPTIBRB_HEALTH_AT_S:-60}"
      for ((i = 0; i < N; i++)); do
          echo "node-$i $(cat "$LOG_DIR/node-$i.host") $(grep -c "was delivered" "$LOCAL_LOG_DIR/node-$i.log" || true)"
      done > "$RUN_DIR/health.tmp" && mv "$RUN_DIR/health.tmp" "$RUN_DIR/health.txt" ) &
    if [ "$PROTOCOL" = "optibrb" ]; then
        bash "$ROOT/das5/run_epochs.sh" \
            "$LOG_DIR" "$COMMITTEE_DIR" "$LEARNING_DIR" \
            "$N" "$F" "$MAX_EPOCHS" "$SEED" "$WINDOW_SIZE" "$DRIFT_DETECTION" \
            "$SWITCH_EPOCH" "$SWITCHED_BYZ_TYPE" "${BYZANTINE_NODE_INDICES[*]}" \
            "$BOOTSTRAPPING_THRESHOLD" > "$RUN_DIR/controller.log" 2>&1 &
        CONTROLLER_PID=$!
    fi
    # Stop at RUN_S, or earlier once the epoch controller has run all epochs.
    for ((t = 0; t < RUN_S; t++)); do
        sleep 1
        if [[ -n "${CONTROLLER_PID:-}" ]] && ! kill -0 "$CONTROLLER_PID" 2>/dev/null; then
            echo "[launch] epoch controller finished after ${t}s"
            break
        fi
    done
    echo "[launch] run length ${RUN_S}s reached"
    stop_with_drain
    # Analyze here, on the local logs, then keep only small artifacts on NFS.
    mkdir -p "$RUN_DIR/analysis" "$RUN_DIR/net"
    PY="$ROOT/learning/.env/bin/python3"; [ -x "$PY" ] || PY=python3
    "$PY" "$ROOT/das5/analyze_results.py" "$RUN_DIR" --warmup-s 0 > "$RUN_DIR/analysis/slurm_local.out" 2>&1 || true
    "$PY" "$ROOT/das5/analyze_bytes.py" "$RUN_DIR" > "$RUN_DIR/analysis/bytes.txt" 2>&1 || true
    grep -h "\[MSG_LOAD\]" "$LOCAL_LOG_DIR"/node-*.log > "$RUN_DIR/net/msg_load.txt" 2>/dev/null || true
    grep -h "\[COMMITTEE_USAGE\]" "$LOCAL_LOG_DIR"/client-*.log > "$RUN_DIR/net/committee_usage_lines.txt" 2>/dev/null || true
    # Client flow-control stats and network settings (both tiny).
    grep -H "\[FLOW\]" "$LOCAL_LOG_DIR"/*.log > "$RUN_DIR/net/flow.txt" 2>/dev/null || true
    grep -H "\[NETCFG\]" "$LOCAL_LOG_DIR"/*.log > "$RUN_DIR/net/netcfg.txt" 2>/dev/null || true
    if [ "$PROTOCOL" = "optibrb" ]; then
        "$PY" "$ROOT/das5/analyze_committee_usage.py" "$RUN_DIR" "$N" > "$RUN_DIR/analysis/committee_usage.txt" 2>&1 || true
    fi
    # Per-window throughput/latency summary (attack timeline figure).
    if [[ "${OPTIBRB_SAVE_SUMMARY:-0}" == 1 ]]; then
        "$PY" "$ROOT/das5/save_run_summary.py" "$RUN_DIR" --byz-nodes "${OPTIBRB_BYZ_NODES:-}" \
            > "$RUN_DIR/summary_stdout.txt" 2>&1 || true
    fi
    cp "$LOG_DIR"/*_net.csv "$LOG_DIR"/*_top.txt "$RUN_DIR/net/" 2>/dev/null || true
    if [[ "${OPTIBRB_KEEP_LOGS:-0}" == 1 ]]; then
        for f in "$LOCAL_LOG_DIR"/*.log; do rm -f "$LOG_DIR/$(basename "$f")"; done
        ls "$LOCAL_LOG_DIR"/*.log | xargs -P 16 -I{} sh -c 'gzip -1 -c "$1" > "$2/$(basename "$1").gz"' _ {} "$LOG_DIR"
    else
        for f in "$LOCAL_LOG_DIR"/*.log; do rm -f "$LOG_DIR/$(basename "$f")"; done
    fi
    rm -rf "$LOCAL_LOG_DIR"
    echo "[launch] analysis done, local logs removed"
elif [ "$PROTOCOL" = "optibrb" ]; then
    bash "$ROOT/das5/run_epochs.sh" \
        "$LOG_DIR" "$COMMITTEE_DIR" "$LEARNING_DIR" \
        "$N" "$F" "$MAX_EPOCHS" "$SEED" "$WINDOW_SIZE" "$DRIFT_DETECTION" \
        "$SWITCH_EPOCH" "$SWITCHED_BYZ_TYPE" "${BYZANTINE_NODE_INDICES[*]}" \
        "$BOOTSTRAPPING_THRESHOLD"

    # Controller finished — stop clients, drain, then replicas; SLURM cleans up.
    stop_with_drain
else
    echo "$PROTOCOL: no epoch controller. SLURM wall-clock will terminate the job."
    echo "Logs: $LOG_DIR"
    wait
fi
