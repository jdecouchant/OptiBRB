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

"$@"
RC=$?

kill "$SAMPLER_PID" 2>/dev/null || true
wait "$SAMPLER_PID" 2>/dev/null || true
sample
exit "$RC"
