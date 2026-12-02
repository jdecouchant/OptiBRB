#!/usr/bin/env bash
# Fault-free throughput/latency sweep for arbitrary n, with optional
# co-location (packing) and network choice. Same per-run pipeline as
# sweep_throughput_parallel.sh: submit, wait, analyze (bytes + throughput),
# drop raw logs, rename to das5_runs/<TAG>/<protocol>_<rate>_<n>_<f>_seed_<s>.
#
# Configuration via environment (defaults in brackets):
#   N [31]  F [10]  RPH [3] replicas/host  CPH [8] clients/host  NET [ib]
#   PROTOCOLS ["optibrb bracha bonomi"]  RATES ["2000 4000"]  SEEDS ["0"]
#   TAG [scale]  MAX_PARALLEL [1]  TIME [00:04:00]  KEEP_LOGS [0]
#
# Example:
#   N=61 F=20 RATES="1000 2000 3000" TAG=scale_n61 \
#     nohup bash das5/sweep_scale.sh > sweep_n61.log 2>&1 &
set -euo pipefail
cd "$(dirname "$0")/.."

N=${N:-31}; F=${F:-10}; RPH=${RPH:-3}; CPH=${CPH:-8}; NET=${NET:-ib}
PROTOCOLS=${PROTOCOLS:-"optibrb bracha bonomi"}
RATES=${RATES:-"2000 4000"}
SEEDS=${SEEDS:-"0"}
TAG=${TAG:-scale}
MAX_PARALLEL=${MAX_PARALLEL:-1}
TIME=${TIME:-00:04:00}
KEEP_LOGS=${KEEP_LOGS:-0}
# Attack mode: BYZ_TYPE != none runs the f replicas 1..F with that fault
# (or REPORTING=1 for the reporting attack), the learner from scratch
# (no initial reputation), EPOCHS epochs, RECOVERY_MS timeout, and keeps the
# learner output for the reputation plots.
BYZ_TYPE=${BYZ_TYPE:-none}
REPORTING=${REPORTING:-0}
EPOCHS=${EPOCHS:-30}
RECOVERY_MS=${RECOVERY_MS:-1000}
BOOT=${BOOT:-5}
SWITCH_EPOCH=${SWITCH_EPOCH:--1}           # adaptive attack: switch at this epoch
SWITCHED_TYPE=${SWITCHED_TYPE:-none}
export OPTIBRB_SAVE_SUMMARY=${SAVE_SUMMARY:-0}
ATTACK=0; [[ "$BYZ_TYPE" != none || "$REPORTING" == 1 ]] && ATTACK=1
(( REPORTING )) && export OPTIBRB_REPORTING_LIES=1
(( SWITCH_EPOCH >= 0 )) && ATTACK=1
ATTACK_TAG=$BYZ_TYPE; (( REPORTING )) && ATTACK_TAG=reporting
(( SWITCH_EPOCH >= 0 )) && ATTACK_TAG="${BYZ_TYPE}-to-${SWITCHED_TYPE}-at${SWITCH_EPOCH}"
ATTACK_TAG=${ATTACK_TAG//:/-}
export DEPS_PREFIX=${DEPS_PREFIX:-/var/scratch/$USER/optibrb_deps}

OUT_ROOT="das5_runs/$TAG"
mkdir -p "$OUT_ROOT"
INITIAL_REPUTATION=$(printf '1.0%.0s,' $(seq 1 "$N")); INITIAL_REPUTATION=${INITIAL_REPUTATION%,}

# Hosts found unresponsive are blacklisted for all later runs.
BLACKLIST=das5/blacklist_hosts.txt; touch "$BLACKLIST"
export OPTIBRB_HEALTH_AT_S=${HEALTH_AT_S:-60}   # launcher snapshot, seconds after start
# Run length (TIME) is enforced by the launcher, which then analyzes on the
# controller's local disk; the SLURM limit gets ANALYSIS_MARGIN_MIN on top.
hms_to_s() { IFS=: read -r h m s <<<"$1"; echo $((10#$h * 3600 + 10#$m * 60 + 10#$s)); }
export OPTIBRB_RUN_S=$(hms_to_s "$TIME")
ANALYSIS_MARGIN_MIN=${ANALYSIS_MARGIN_MIN:-12}
S=$((OPTIBRB_RUN_S + ANALYSIS_MARGIN_MIN * 60))
SLURM_TIME=$(printf "%02d:%02d:%02d" $((S / 3600)) $((S % 3600 / 60)) $((S % 60)))
export OPTIBRB_KEEP_LOGS=$KEEP_LOGS
MAX_TRIES=${MAX_TRIES:-3}
BLACKLIST_ON_UNHEALTHY=${BLACKLIST_ON_UNHEALTHY:-0}   # stuck replicas are not host-related
blacklist_csv() { sort -u "$BLACKLIST" | grep . | paste -sd, -; }

# Health check: every replica must have BRB-delivered within HEALTH_WAIT_S
# of startup. Prints the hosts of replicas that did not (empty = healthy).
unhealthy_hosts() {
    # The launcher writes das5_runs/<id>/health.txt ("node-i host count")
    # OPTIBRB_HEALTH_AT_S seconds after start, from its local logs.
    local health="das5_runs/$1/health.txt"
    until [[ -s "$health" ]]; do
        squeue -h -j "$1" 2>/dev/null | grep -q . || return 0
        sleep 5
    done
    # A replica is unhealthy if it delivered less than half of the median
    # replica's count (a stuck replica can deliver a few broadcasts first).
    local counts=() hosts=() i name host c
    while read -r name host c; do
        i=${name#node-}; counts[$i]=${c:-0}; hosts[$i]=$host
    done < "$health"
    local median
    median=$(printf '%s\n' "${counts[@]}" | sort -n | awk '{a[NR]=$1} END{print a[int((NR+1)/2)]}')
    for ((i = 0; i < N; i++)); do
        (( ATTACK && i >= 1 && i <= F )) && continue   # faulty replicas may lag by design
        if (( counts[i] * 2 < median )); then
            echo "node-$i@${hosts[$i]}"
        fi
    done | sort -u
}

job_id_from() { grep -o 'Submitted batch job [0-9]*' <<<"$1" | grep -o '[0-9]*' || true; }
wait_for_job() { while squeue -h -j "$1" 2>/dev/null | grep -q .; do sleep 15; done; }

run_one() {
    local protocol=$1 rate=$2 seed=$3
    local dest="$OUT_ROOT/${protocol}_${rate}_${N}_${F}_seed_${seed}"
    (( ATTACK )) && dest="$OUT_ROOT/${protocol}_${rate}_${N}_${F}_${ATTACK_TAG}_seed_${seed}"
    [[ -e "$dest" ]] && { echo "SKIP $dest exists"; return 0; }
    local extra=()
    if (( ATTACK )); then
        extra=(--max-epochs "$EPOCHS" --bootstrapping-threshold "$BOOT"
               --recovery-timeout-ms "$RECOVERY_MS"
               --switch-epoch "$SWITCH_EPOCH" --switched-byz-type "$SWITCHED_TYPE")
    elif [[ "$protocol" == optibrb ]]; then
        extra=(--initial-reputation "$INITIAL_REPUTATION" --bootstrapping-threshold 0
               --recovery-timeout-ms 500000)
    fi
    local out run_id bad try
    for ((try = 1; try <= MAX_TRIES; try++)); do
        out=$(bash das5/submit.sh --n "$N" --f "$F" --byz-nodes "$(seq -s, 1 "$F")" \
            --byz-type "$BYZ_TYPE" --protocol "$protocol" --delay-ms 0 --time "$SLURM_TIME" \
            --desired-rate "$rate" --seed "$seed" \
            --replicas-per-host "$RPH" --clients-per-host "$CPH" --net "$NET" \
            --exclude-hosts "$(blacklist_csv)" \
            "${extra[@]}") || { echo "$out"; return 1; }
        echo "$out" | tail -2
        run_id=$(job_id_from "$out"); [[ -n "$run_id" ]] || return 1
        bad=$(unhealthy_hosts "$run_id")
        [[ -z "$bad" ]] && break
        echo "UNHEALTHY (try $try): replicas [$(echo $bad)] stuck; resubmitting"
        (( BLACKLIST_ON_UNHEALTHY )) && sed 's/.*@//' <<<"$bad" >> "$BLACKLIST"
        echo "$(date +%F_%T) job=$run_id n=$N net=$NET protocol=$protocol hosts=$(echo $bad)" >> das5/blacklist_events.log
        scancel "$run_id"; wait_for_job "$run_id"
        mv "das5_runs/$run_id" "$OUT_ROOT/unhealthy_$run_id" 2>/dev/null || true
    done
    [[ -z "$bad" ]] || { echo "ERROR: still unhealthy after $MAX_TRIES tries"; return 1; }
    wait_for_job "$run_id"
    local run_dir="das5_runs/$run_id"
    [[ -d "$run_dir" ]] || { echo "ERROR: no $run_dir"; return 1; }
    # analysis, bytes, msg_load and net counters were produced in-job by launch.sh
    grep -q "THROUGHPUT:" "$run_dir/analysis/slurm_local.out" 2>/dev/null \
        || echo "WARNING: in-job analysis missing for $run_dir"
    if (( ! KEEP_LOGS )); then
        rm -rf "$run_dir/logs"
        (( ATTACK )) || rm -rf "$run_dir/learning"
    fi
    mv "$run_dir" "$dest"
    echo "done: $dest (job $run_id) $(grep -h -m1 'THROUGHPUT:' "$dest"/analysis/slurm_*.out 2>/dev/null | cut -c1-40)"
}

FAILED=0
throttle() { while (( $(jobs -rp | wc -l) >= MAX_PARALLEL )); do wait -n || FAILED=1; done; }
for seed in $SEEDS; do
  for rate in $RATES; do
    for protocol in $PROTOCOLS; do
      throttle; (( FAILED )) && break 3
      tag="${protocol}_n${N}_r${rate}_s${seed}"
      run_one "$protocol" "$rate" "$seed" 2>&1 | sed -u "s/^/[$tag] /" &
    done
  done
done
for p in $(jobs -p); do wait "$p" || FAILED=1; done
(( FAILED )) && { echo "[sweep] a run failed"; exit 1; }
echo "[sweep] all runs complete"
