#!/bin/bash
# net_sample.sh OUT_CSV CMD [ARGS...]
#
# Runs CMD while periodically appending this node's /proc/net/dev RX/TX byte
# counters to OUT_CSV (one row per interface per sample, cumulative kernel
# counters). Used by launch.sh to measure bytes-on-the-network per protocol:
# post-processing takes per-interface deltas between two timestamps and sums
# them across nodes.
#
# Sampling is periodic rather than start/end-only because SLURM kills the
# step group at teardown (bracha/bonomi runs end by wall clock), so a final
# snapshot is never guaranteed to run — with periodic samples the truncation
# error is bounded by one interval.
set -u

OUT="$1"; shift
INTERVAL_S="${NET_SAMPLE_INTERVAL_S:-5}"

sample() {
    awk -v ts="$(date +%s.%N)" '
        NR > 2 {
            pos = index($0, ":");
            iface = substr($0, 1, pos - 1); gsub(/ /, "", iface);
            n = split(substr($0, pos + 1), f, " ");
            print ts "," iface "," f[1] "," f[9];
        }' /proc/net/dev >> "$OUT"
}

echo "ts,iface,rx_bytes,tx_bytes" > "$OUT"
sample

( while sleep "$INTERVAL_S"; do sample; done ) &
SAMPLER_PID=$!

# Optional per-thread CPU sampling of this user's processes on the host
# (CPU_SAMPLE=1): top in batch/thread mode, one snapshot every INTERVAL_S.
TOP_PID=""
if [ "${CPU_SAMPLE:-0}" = "1" ]; then
    top -b -H -d "$INTERVAL_S" -u "$USER" -w 200 2>/dev/null \
        | awk '/^top -/ {print; next} $9+0 >= 5 {print}' > "${OUT%_net.csv}_top.txt" &
    TOP_PID=$!
fi

# Run CMD as a child and forward SIGUSR1 (the controller's adaptive byz
# switch, sent to the srun task = this wrapper) to it. Without the trap bash
# dies on SIGUSR1, the srun step ends and the replica is killed (2026-12-02).
"$@" &
CHILD=$!
trap 'kill -USR1 "$CHILD" 2>/dev/null' USR1
while true; do
    wait "$CHILD"; RC=$?
    kill -0 "$CHILD" 2>/dev/null || break
done

kill "$SAMPLER_PID" $TOP_PID 2>/dev/null || true
wait "$SAMPLER_PID" 2>/dev/null || true
sample
exit "$RC"
