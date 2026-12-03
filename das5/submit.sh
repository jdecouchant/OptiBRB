#!/usr/bin/env bash
# Submit das5/launch.sh to SLURM with runtime-configurable parameters.
#
# Usage:
#   bash das5/submit.sh [options]
#
# All parameters have sensible defaults and are forwarded to launch.sh via
# environment variables (sbatch --export=ALL).

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"

usage() {
    cat <<EOF
Usage: $(basename "$0") [options]

  --protocol        PROTO      Protocol to run: optibrb|bracha|bonomi (default: optibrb)
  --n               N          Number of replicas (default: 13)
  --f               F          Max Byzantine faults (default: 3; need n >= 3f+1)
  --byz-nodes       i,j,...    Comma-separated faulty replica indices (default: 1,2,3)
  --byz-type        TYPE       Byzantine behavior: none|silent|equivocate|slow:NNN|pdelay:P:NNN|pomit:P (default: silent)
  --max-epochs      E          Epochs to run; 0 = unlimited (default: 30; optibrb only)
  --switch-epoch    E          Epoch at which to switch fault behavior; -1 = never (default: -1)
  --switched-byz-type TYPE     Fault behavior after the switch (default: none)
  --seed            S          Learner RNG seed (default: 0; optibrb only)
  --window-size     W          Learner sliding-window size in epochs (default: 20; optibrb only)
  --drift-detection true|false Enable drift detection in the learner (default: true; optibrb only)
  --delay-ms        MS         Baseline outgoing-message delay for all nodes, ms (default: 0)
  --desired-rate    M          Target total messages/s across all clients; each client sends M/N
                               msg/s (overrides default broadcast interval; default: 0 = use 1 msg/s per client)
  --initial-reputation R,R,..  Comma-separated reputation scores (0.0-1.0), one per process.
                               Seeds the learner's prior for epoch 0 instead of uniform; the
                               eligibility filter is active from the very first epoch.
                               (default: empty = uniform prior / standard bootstrapping)
  --bootstrapping-threshold T  Epoch at which the reputation eligibility filter activates (default: 5)
  --recovery-timeout-ms MS     Recovery timeout in milliseconds; sweep interval = 10% of this (default: 5000)
  --time            HH:MM:SS   SLURM wall-clock limit (default: 00:30:00)
  --replicas-per-host K        Co-locate K replicas per node (default: 1 = dedicated nodes)
  --clients-per-host  K        Co-locate K clients per node (default: 1)
  --net             eth|ib     Network for protocol traffic: eth = 1 Gb/s Ethernet (default),
                               ib = IPoIB over 56 Gb/s InfiniBand
  --exclude-hosts   H1,H2,..   DAS5 machines never to allocate (Slurm --exclude)
  --replica-cpus    C          CPUs per replica srun step (default: 5)
  --replica-mem     M          Memory per replica srun step (default: 12G)
  -h, --help                   Show this help and exit

Examples:
  # OptiBRB static silent adversary, n=13 f=3
  bash das5/submit.sh --n 13 --f 3 --byz-nodes 1,2,3 --byz-type silent

  # OptiBRB throughput test: 26 total msgs/s across 13 clients (2 msgs/s each)
  bash das5/submit.sh --n 13 --f 3 --byz-nodes 1,2,3 --byz-type none --desired-rate 26

  # Bracha throughput test: 26 total msgs/s, no epochs/learning
  bash das5/submit.sh --protocol bracha --n 13 --f 3 --byz-nodes 1,2,3 --byz-type none --desired-rate 26

  # Bracha normal test (correctness): each client sends 3 messages at 1 msg/s
  bash das5/submit.sh --protocol bracha --n 13 --f 3 --byz-nodes 1,2,3 --byz-type silent

  # OptiBRB adaptive: start honest, turn silent at epoch 15
  bash das5/submit.sh --n 13 --f 3 --byz-nodes 1,2,3 --byz-type none \\
      --switch-epoch 15 --switched-byz-type silent --max-epochs 40 --time 00:45:00
EOF
}

# ── Defaults ──────────────────────────────────────────────────────────────────
PROTOCOL="optibrb"
N=13
F=3
BYZ_NODES="1,2,3"
BYZ_TYPE="silent"
MAX_EPOCHS=30
SWITCH_EPOCH=-1
SWITCHED_BYZ_TYPE="none"
SEED=0
WINDOW_SIZE=20
DRIFT_DETECTION=false
DELAY_MS=0
DESIRED_RATE=0
INITIAL_REPUTATION=""
BOOTSTRAPPING_THRESHOLD=5
RECOVERY_TIMEOUT_MS=5000
TIME_LIMIT="00:30:00"
RPH=1
CPH=1
REPLICA_CPUS=5
REPLICA_MEM=12G
NET=eth
EXCLUDE_HOSTS=""

# ── Parse args ────────────────────────────────────────────────────────────────
while [[ $# -gt 0 ]]; do
    case $1 in
        --protocol)           PROTOCOL=$2;            shift 2 ;;
        --n)                  N=$2;                   shift 2 ;;
        --f)                  F=$2;                   shift 2 ;;
        --byz-nodes)          BYZ_NODES=$2;           shift 2 ;;
        --byz-type)           BYZ_TYPE=$2;            shift 2 ;;
        --max-epochs)         MAX_EPOCHS=$2;          shift 2 ;;
        --switch-epoch)       SWITCH_EPOCH=$2;        shift 2 ;;
        --switched-byz-type)  SWITCHED_BYZ_TYPE=$2;  shift 2 ;;
        --seed)               SEED=$2;                shift 2 ;;
        --window-size)        WINDOW_SIZE=$2;         shift 2 ;;
        --drift-detection)    DRIFT_DETECTION=$2;     shift 2 ;;
        --delay-ms)           DELAY_MS=$2;            shift 2 ;;
        --desired-rate)       DESIRED_RATE=$2;        shift 2 ;;
        --initial-reputation)      INITIAL_REPUTATION=$2;          shift 2 ;;
        --bootstrapping-threshold) BOOTSTRAPPING_THRESHOLD=$2;     shift 2 ;;
        --recovery-timeout-ms)     RECOVERY_TIMEOUT_MS=$2;         shift 2 ;;
        --time)                    TIME_LIMIT=$2;                   shift 2 ;;
        --replicas-per-host)       RPH=$2;                          shift 2 ;;
        --clients-per-host)        CPH=$2;                          shift 2 ;;
        --replica-cpus)            REPLICA_CPUS=$2;                 shift 2 ;;
        --exclude-hosts)           EXCLUDE_HOSTS=$2;                shift 2 ;;
        --net)                     NET=$2;                          shift 2 ;;
        --replica-mem)             REPLICA_MEM=$2;                  shift 2 ;;
        -h|--help)            usage; exit 0 ;;
        *) echo "ERROR: unknown option: $1"; echo ""; usage; exit 1 ;;
    esac
done

# ── Validate ──────────────────────────────────────────────────────────────────
if [[ "$PROTOCOL" != "optibrb" && "$PROTOCOL" != "bracha" && "$PROTOCOL" != "bonomi" ]]; then
    echo "ERROR: invalid --protocol '$PROTOCOL' (valid: optibrb, bracha, bonomi)"
    exit 1
fi
if (( N > 63 )); then
    echo "ERROR: n=$N > 63: committees are single 64-bit bitmaps (message.h)"
    exit 1
fi
if (( N < 3 * F + 1 )); then
    echo "ERROR: n=$N must be >= 3*f+1=$((3*F+1))"
    exit 1
fi

BYZ_NODE_COUNT=$(tr -dc ',' <<< "$BYZ_NODES" | wc -c)
if [[ "$BYZ_NODES" != "" ]]; then
    BYZ_NODE_COUNT=$(( BYZ_NODE_COUNT + 1 ))
fi
if (( BYZ_NODE_COUNT != F )); then
    echo "ERROR: number of byzantine nodes ($BYZ_NODE_COUNT) must equal f=$F"
    echo "       --byz-nodes '$BYZ_NODES' has $BYZ_NODE_COUNT entries"
    exit 1
fi

valid_byz_type() { case $1 in none|silent|equivocate|slow:*|pdelay:*:*|pomit:*|selective:*) return 0 ;; *) return 1 ;; esac; }

if ! valid_byz_type "$BYZ_TYPE"; then
    echo "ERROR: invalid --byz-type '$BYZ_TYPE' (valid: none, silent, equivocate, slow:NNN)"
    exit 1
fi
if ! valid_byz_type "$SWITCHED_BYZ_TYPE"; then
    echo "ERROR: invalid --switched-byz-type '$SWITCHED_BYZ_TYPE' (valid: none, silent, equivocate, slow:NNN)"
    exit 1
fi
if (( SWITCH_EPOCH >= 0 )) && (( SWITCH_EPOCH >= MAX_EPOCHS )) && (( MAX_EPOCHS > 0 )); then
    echo "ERROR: --switch-epoch=$SWITCH_EPOCH >= --max-epochs=$MAX_EPOCHS (would never trigger)"
    exit 1
fi

# 1 dedicated controller (batch host) + ceil(N/RPH) replica hosts + ceil(N/CPH)
# client hosts. RPH=CPH=1 gives the original 2N+1 layout.
NODES_NEEDED=$(( 1 + (N + RPH - 1) / RPH + (N + CPH - 1) / CPH ))
if (( RPH * REPLICA_CPUS > 32 )); then
    echo "ERROR: $RPH replicas x $REPLICA_CPUS CPUs exceeds the 32 hw threads of a DAS5 node"
    exit 1
fi

# ── Export to the batch script ────────────────────────────────────────────────
export OPTIBRB_PROTOCOL="$PROTOCOL"
export OPTIBRB_N=$N
export OPTIBRB_F=$F
export OPTIBRB_BYZ_NODES="$BYZ_NODES"
export OPTIBRB_BYZ_TYPE="$BYZ_TYPE"
export OPTIBRB_MAX_EPOCHS=$MAX_EPOCHS
export OPTIBRB_SWITCH_EPOCH=$SWITCH_EPOCH
export OPTIBRB_SWITCHED_BYZ_TYPE="$SWITCHED_BYZ_TYPE"
export OPTIBRB_SEED=$SEED
export OPTIBRB_WINDOW_SIZE=$WINDOW_SIZE
export OPTIBRB_DRIFT_DETECTION=$DRIFT_DETECTION
export OPTIBRB_DELAY_MS=$DELAY_MS
export OPTIBRB_DESIRED_RATE=$DESIRED_RATE
export OPTIBRB_INITIAL_REPUTATION="$INITIAL_REPUTATION"
export OPTIBRB_BOOTSTRAPPING_THRESHOLD=$BOOTSTRAPPING_THRESHOLD
export OPTIBRB_RECOVERY_TIMEOUT_MS=$RECOVERY_TIMEOUT_MS
export OPTIBRB_REPLICAS_PER_HOST=$RPH
export OPTIBRB_CLIENTS_PER_HOST=$CPH
export OPTIBRB_REPLICA_CPUS=$REPLICA_CPUS
export OPTIBRB_REPLICA_MEM=$REPLICA_MEM
export OPTIBRB_NET=$NET

# ── Print summary and submit ──────────────────────────────────────────────────
echo "=== DAS5 submit (protocol=$PROTOCOL) ==="
echo "  N=$N  F=$F  byz_nodes=[$BYZ_NODES]  byz_type=$BYZ_TYPE"
if (( SWITCH_EPOCH >= 0 )); then
    echo "  Adaptive fault: switch at epoch $SWITCH_EPOCH → $SWITCHED_BYZ_TYPE"
fi
echo "  max_epochs=$MAX_EPOCHS  seed=$SEED  window=$WINDOW_SIZE  drift=$DRIFT_DETECTION  delay_ms=$DELAY_MS  desired_rate=$DESIRED_RATE  bootstrapping_threshold=$BOOTSTRAPPING_THRESHOLD  recovery_timeout_ms=$RECOVERY_TIMEOUT_MS"
if [[ -n "$INITIAL_REPUTATION" ]]; then
    echo "  initial_reputation=[$INITIAL_REPUTATION]"
fi
echo "  SLURM: nodes=$NODES_NEEDED  time=$TIME_LIMIT  packing: ${RPH} replicas/host, ${CPH} clients/host"
echo ""

EXCLUDE_ARGS=()
if [[ -n "$EXCLUDE_HOSTS" ]]; then
    EXCLUDE_ARGS=(--exclude="$EXCLUDE_HOSTS")
    echo "  excluding hosts: $EXCLUDE_HOSTS"
fi

sbatch \
    "${EXCLUDE_ARGS[@]}" \
    --nodes="$NODES_NEEDED" \
    --time="$TIME_LIMIT" \
    --mem=0 \
    --export=ALL \
    "$SCRIPT_DIR/launch.sh"
