#!/bin/sh
# Apply tc/netem BEFORE launching the BRB binary, so every salticidae TCP
# handshake happens under the emulated delay. Previously the harness applied
# netem via `docker exec` AFTER the container (and its connections) were already
# live; swapping the root qdisc on a live interface dropped in-flight segments
# on whichever links happened to have traffic at that instant, triggering a
# 1s+2s TCP RTO backoff -> multi-second straggler deliveries on the optimistic
# path (which has zero committee slack). Shaping from inside the container at
# t=0 removes that race entirely.
#
# NETEM_DELAY_MS / NETEM_JITTER_MS are injected per-node by the compose
# generator (see test/docker.go). Absent or 0 delay -> no shaping (matches the
# old behavior where DelayMs == 0 nodes and clients were left unshaped).
set -e

if [ -n "$NETEM_DELAY_MS" ] && [ "$NETEM_DELAY_MS" -gt 0 ]; then
    if [ -n "$NETEM_JITTER_MS" ] && [ "$NETEM_JITTER_MS" -gt 0 ]; then
        tc qdisc add dev eth0 root netem delay "${NETEM_DELAY_MS}ms" "${NETEM_JITTER_MS}ms"
    else
        tc qdisc add dev eth0 root netem delay "${NETEM_DELAY_MS}ms"
    fi
fi

exec "$@"
