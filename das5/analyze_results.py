#!/usr/bin/env python3
"""Compute throughput and end-to-end latency for an OptiBRB DAS5 run.

This is a *post-processing* analysis over the logs a run leaves on shared NFS
(``das5_runs/<job_id>/logs/``). Run it on the login node after (or during) a
run -- the compute nodes are reclaimed when the SLURM job ends, but the logs
persist on NFS.

Why parse logs instead of measuring on the client node?
  * The client process never learns when a message is BRB-delivered (no acks),
    so it cannot, on its own, measure end-to-end latency or system throughput.
  * Delivery happens on the replicas. Every correct replica delivers every
    message exactly once and logs a "was delivered" line whose own wall-clock
    timestamp is the delivery instant.
  * DAS5 nodes are tightly NTP-synced (observed: the same message's delivery
    timestamp agrees across replicas to ~0.1 ms), so wall-clock timestamps are
    directly comparable *across* nodes. This is what makes a cross-node
    end-to-end latency (client-send -> replica-deliver) trustworthy.

Metrics
-------
THROUGHPUT: deliveries that happened while the client was still sending,
  divided by the send-window duration; median across honest replicas. One
  number, two regimes, no case-splitting:
    * below saturation it equals the offered load (the system keeps up);
    * at saturation it is the sustained capacity (the post-send drain, which
      runs unrealistically fast once clients stop competing for CPU/network,
      is excluded).
  A "message loss" line separately reports in-window sends that were NEVER
  delivered (protocol failure, not slowness).

Latency (end-to-end): for every (replica, message) pair,
  deliver_time(replica, bid) - send_time(bid), where send_time comes from the
  client's "[BROADCAST] bid=..." line. Reported as a distribution
  (p50/p90/p95/p99/mean/max). This is the time from a broadcaster initiating a
  broadcast to a correct process delivering it -- the standard BRB latency.

  Older runs (before the client logged "[BROADCAST]") have no client send
  timestamps; the script then falls back to the replica-side "[LATENCY]" lines
  (receipt-of-SEND -> deliver) and says so.

Usage
-----
    python3 das5/analyze_results.py das5_runs/<job_id>
    python3 das5/analyze_results.py das5_runs/<job_id>/logs --byz-nodes 1,2,3
    python3 das5/analyze_results.py <run> --warmup-s 10 --csv

Only the Python standard library is used.
"""

import argparse
import glob
import os
import re
import statistics
import sys

TS_RE = re.compile(r"^(\d{2}):(\d{2}):(\d{2})\.(\d+)")
DELIVER_RE = re.compile(r"bid=([^>]+)> was delivered")
BROADCAST_RE = re.compile(r"\[BROADCAST\] bid=(\S+)")
LATENCY_RE = re.compile(r"\[LATENCY\] (node-\d+) epoch (\d+) bid=(\S+) latency=([\d.]+) ms")


def parse_ts(line):
    m = TS_RE.match(line)
    if not m:
        return None
    h, mn, s, frac = m.groups()
    return int(h) * 3600 + int(mn) * 60 + int(s) + float("0." + frac)


def unwrap(t, ref):
    if t is not None and ref is not None and t < ref - 1.0:
        return t + 86400.0
    return t


def percentiles(values, ps):
    if not values:
        return {p: float("nan") for p in ps}
    sv = sorted(values)
    out = {}
    n = len(sv)
    for p in ps:
        if n == 1:
            out[p] = sv[0]
            continue
        rank = (p / 100.0) * (n - 1)
        lo = int(rank)
        hi = min(lo + 1, n - 1)
        out[p] = sv[lo] + (rank - lo) * (sv[hi] - sv[lo])
    return out


def resolve_logs_dir(path):
    if os.path.isdir(os.path.join(path, "logs")):
        return os.path.join(path, "logs")
    return path


def node_index(filename):
    m = re.search(r"node-(\d+)\.log$", filename)
    return int(m.group(1)) if m else None


def parse_replica_log(path):
    """Return (deliver_times: {bid: ts}, deliver_order: [ts...] in file order)."""
    deliver_times = {}
    deliver_ts_list = []
    prev = None
    with open(path, errors="replace") as fh:
        for line in fh:
            if "was delivered" not in line:
                continue
            ts = parse_ts(line)
            if ts is None:
                continue
            ts = unwrap(ts, prev) if prev is not None else ts
            prev = ts
            m = DELIVER_RE.search(line)
            if not m:
                continue
            bid = m.group(1)
            deliver_times[bid] = ts
            deliver_ts_list.append(ts)
    return deliver_times, deliver_ts_list


def parse_client_sends(logs_dir):
    """Return {bid: send_ts} merged across all client-*.log files."""
    sends = {}
    for path in sorted(glob.glob(os.path.join(logs_dir, "client-*.log"))):
        prev = None
        with open(path, errors="replace") as fh:
            for line in fh:
                if "[BROADCAST]" not in line:
                    continue
                ts = parse_ts(line)
                if ts is None:
                    continue
                ts = unwrap(ts, prev) if prev is not None else ts
                prev = ts
                m = BROADCAST_RE.search(line)
                if m:
                    sends[m.group(1)] = ts
    return sends


def parse_replica_side_latency(logs_dir):
    """Fallback: {bid: latency_ms} and {bid: epoch} from [LATENCY] lines (any node)."""
    lat = {}
    epoch_of = {}
    for path in sorted(glob.glob(os.path.join(logs_dir, "node-*.log"))):
        with open(path, errors="replace") as fh:
            for line in fh:
                if "[LATENCY]" not in line:
                    continue
                m = LATENCY_RE.search(line)
                if not m:
                    continue
                _node, epoch, bid, latency = m.groups()
                lat.setdefault(bid, float(latency))
                epoch_of.setdefault(bid, int(epoch))
    return lat, epoch_of


def steady_window(ts_list, warmup_frac, cooldown_frac, warmup_s, cooldown_s):
    """Return (lo, hi) wall-clock bounds of the steady-state window."""
    t0, t1 = ts_list[0], ts_list[-1]
    span = t1 - t0
    lo = t0 + (warmup_s if warmup_s is not None else warmup_frac * span)
    hi = t1 - (cooldown_s if cooldown_s is not None else cooldown_frac * span)
    if hi <= lo:  # degenerate (very short run) -> fall back to full span
        lo, hi = t0, t1
    return lo, hi


def throughput_for_replica(ts_list, lo, hi):
    in_win = [t for t in ts_list if lo <= t <= hi]
    dur = hi - lo
    if dur <= 0 or not in_win:
        return 0.0, len(in_win), dur
    return len(in_win) / dur, len(in_win), dur


def per_second_series(ts_list, t0):
    buckets = {}
    for t in ts_list:
        b = int(t - t0)
        buckets[b] = buckets.get(b, 0) + 1
    return buckets


def cumulative_at_seconds(sorted_ts, t0, n_secs):
    """cum[s] = number of timestamps <= t0 + s, for s in 0..n_secs (inclusive)."""
    cum = [0] * (n_secs + 1)
    j = 0
    n = len(sorted_ts)
    for s in range(n_secs + 1):
        bound = t0 + s
        while j < n and sorted_ts[j] <= bound:
            j += 1
        cum[s] = j
    return cum


def lin_slope(ys):
    """Least-squares slope of ys vs index 0..len-1 (msgs per second here)."""
    n = len(ys)
    if n < 2:
        return 0.0
    xs = range(n)
    mx = (n - 1) / 2.0
    my = sum(ys) / n
    num = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
    den = sum((x - mx) ** 2 for x in xs)
    return num / den if den else 0.0


def saturation_report(send_ts_sorted, deliver_ts_sorted):
    """Backlog = (messages sent so far) - (messages delivered so far) over time.

    A bounded backlog means the system keeps up (throughput == offered load).
    A backlog that grows while the client is still sending means the system is
    saturated and the delivery rate is its capacity, below the offered load.
    """
    t0 = send_ts_sorted[0]
    last_send = send_ts_sorted[-1]
    end = max(send_ts_sorted[-1], deliver_ts_sorted[-1]) if deliver_ts_sorted else last_send
    n_secs = int(end - t0) + 1
    cs = cumulative_at_seconds(send_ts_sorted, t0, n_secs)
    cd = cumulative_at_seconds(deliver_ts_sorted, t0, n_secs)
    backlog = [cs[s] - cd[s] for s in range(n_secs + 1)]

    send_secs = int(last_send - t0)  # index of the last second the client was sending
    # Slope over the sending window only (after that the backlog just drains).
    slope = lin_slope(backlog[: send_secs + 1]) if send_secs >= 1 else 0.0
    return {
        "max_backlog": max(backlog) if backlog else 0,
        "backlog_at_last_send": backlog[send_secs] if 0 <= send_secs < len(backlog) else 0,
        "slope": slope,
        "send_secs": send_secs,
        "cum_sent": cs,
        "cum_delivered": cd,
        "backlog": backlog,
    }


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("run", help="das5_runs/<job_id> or a logs/ directory")
    ap.add_argument("--byz-nodes", default="",
                    help="comma-separated replica indices to exclude as faulty "
                         "(default: auto-detect from delivery counts)")
    ap.add_argument("--warmup-s", type=float, default=10.0,
                    help="seconds to drop at the start of the run from BOTH the "
                         "latency stats and the steady-state throughput (default 10). "
                         "Excludes TCP-connection warmup: at startup the client's first "
                         "messages sit in a send queue until peer connections are up, "
                         "which inflates their end-to-end latency.")
    ap.add_argument("--cooldown-frac", type=float, default=0.1,
                    help="fraction of the delivery span to drop at the end, used only "
                         "by the fallback windowed throughput estimate (default 0.1)")
    ap.add_argument("--cooldown-s", type=float, default=None,
                    help="absolute seconds to drop at the end (overrides --cooldown-frac)")
    ap.add_argument("--out-dir", default=None,
                    help="where to write CSVs (default: <run>/analysis)")
    ap.add_argument("--csv", action="store_true",
                    help="write per-message latency and throughput time-series CSVs")
    args = ap.parse_args()

    logs_dir = resolve_logs_dir(args.run)
    if not os.path.isdir(logs_dir):
        sys.exit(f"ERROR: not a directory: {logs_dir}")

    replica_logs = sorted(glob.glob(os.path.join(logs_dir, "node-*.log")), key=node_index)
    if not replica_logs:
        sys.exit(f"ERROR: no node-*.log files in {logs_dir}")

    # Parse replicas.
    replicas = {}  # idx -> (deliver_times dict, deliver_ts_list)
    for path in replica_logs:
        idx = node_index(path)
        replicas[idx] = parse_replica_log(path)

    counts = {idx: len(v[1]) for idx, v in replicas.items()}
    max_count = max(counts.values()) if counts else 0

    if args.byz_nodes.strip():
        byz = {int(x) for x in args.byz_nodes.split(",") if x.strip() != ""}
    else:
        byz = {idx for idx, c in counts.items() if max_count and c < 0.5 * max_count}

    honest = sorted(idx for idx in replicas if idx not in byz)
    if not honest:
        sys.exit("ERROR: no honest replicas with deliveries found")

    print("=" * 72)
    print(f"Run: {args.run}")
    print(f"Logs: {logs_dir}")
    print(f"Replicas: {len(replicas)}  honest: {honest}  excluded (faulty): {sorted(byz)}")
    print("=" * 72)
    print("\n## Delivery counts per replica")
    for idx in sorted(replicas):
        tag = "  (excluded)" if idx in byz else ""
        print(f"  node-{idx:<2} delivered {counts[idx]}{tag}")

    # Parse client send timestamps up front: they give the offered load and a
    # burst-immune throughput, and they drive the saturation check below.
    sends = parse_client_sends(logs_dir)
    send_ts_sorted = sorted(sends.values()) if sends else []
    warmup_s = args.warmup_s

    # Steady-state send window: drop the first warmup_s seconds of broadcasting
    # (TCP-connection warmup) so neither throughput nor latency is skewed by it.
    win_lo = (send_ts_sorted[0] + warmup_s) if send_ts_sorted else None
    win_hi = send_ts_sorted[-1] if send_ts_sorted else None
    window_dur = (win_hi - win_lo) if (win_lo is not None and win_hi > win_lo) else 0.0
    bids_in_window = ({bid for bid, st in sends.items() if st >= win_lo}
                      if win_lo is not None else set())
    offered_rate = (len(bids_in_window) / window_dur) if window_dur > 0 else None

    print("\n## Throughput")
    if offered_rate is not None:
        # THE throughput: deliveries that happened while the client was still
        # sending, divided by the send window. Below saturation this equals
        # the offered load (system keeps up); at saturation it is the
        # sustained capacity. The post-send drain is excluded on purpose —
        # once clients stop, replicas burn down the backlog at a rate they
        # could never sustain under load, which would inflate the number.
        tput = {idx: sum(1 for t in replicas[idx][1] if win_lo <= t <= win_hi)
                     / window_dur for idx in honest}
        tvals = list(tput.values())
        print(f"  offered load: {offered_rate:8.1f} msg/s   ({len(bids_in_window)} msgs "
              f"sent in {window_dur:.1f}s window, first {warmup_s:.0f}s trimmed)")
        print(f"  THROUGHPUT:   {statistics.median(tvals):8.1f} msg/s   (median across honest "
              f"replicas: deliveries while the client was sending / send window)")
        print(f"    per-replica min/max: {min(tvals):.1f} / {max(tvals):.1f} msg/s")

        # Loss check: in-window sends that never got delivered anywhere/anytime.
        min_delivered = min(sum(1 for bid in bids_in_window if bid in replicas[idx][0])
                            for idx in honest)
        lost = len(bids_in_window) - min_delivered
        if lost:
            print(f"  message loss: {lost} of {len(bids_in_window)} in-window sends were "
                  f"NEVER delivered on some replica — protocol failure, investigate")
        else:
            print(f"  message loss: 0  (every in-window send was eventually delivered "
                  f"on every honest replica)")
    else:
        # No client send timestamps -> fall back to a windowed steady-state
        # estimate. This is sensitive to delivery bursts and can read ABOVE the
        # offered load while a startup/recovery backlog drains; prefer a re-run
        # with the current binary (which logs [BROADCAST]).
        print("  NOTE: no client [BROADCAST] lines found -> using a windowed")
        print("        steady-state estimate. This is sensitive to delivery bursts")
        print("        (it can read above the true offered load while a backlog")
        print("        drains). Re-run with the current binary for a robust number.")
        cd = ("%ss" % args.cooldown_s if args.cooldown_s is not None
              else "%.0f%% of span" % (args.cooldown_frac * 100))
        print(f"  window trim: warmup={warmup_s:.0f}s cooldown={cd}")
        per_replica_tput = {}
        for idx in honest:
            ts_list = replicas[idx][1]
            if len(ts_list) < 2:
                continue
            lo, hi = steady_window(ts_list, 0.0, args.cooldown_frac,
                                   warmup_s, args.cooldown_s)
            tput, n_win, dur = throughput_for_replica(ts_list, lo, hi)
            per_replica_tput[idx] = tput
            print(f"  node-{idx:<2} {tput:8.1f} msg/s   ({n_win} msgs over {dur:.1f}s window)")
        if per_replica_tput:
            vals = list(per_replica_tput.values())
            print(f"\n  median  throughput (approx): {statistics.median(vals):8.1f} msg/s")
            print(f"  mean    throughput (approx): {statistics.mean(vals):8.1f} msg/s")
            print(f"  min/max throughput (approx): {min(vals):8.1f} / {max(vals):.1f} msg/s")

    # ---- Saturation check --------------------------------------------------
    sat = None
    if send_ts_sorted and offered_rate is not None:
        rep = max(honest, key=lambda i: len(replicas[i][1]))
        deliver_sorted = sorted(replicas[rep][1])
        sat = saturation_report(send_ts_sorted, deliver_sorted)
        # Saturated if the backlog both grows materially while sending AND ends
        # the send window well above one second of offered load.
        grow_thresh = max(1.0, 0.05 * offered_rate)
        saturated = (sat["slope"] > grow_thresh
                     and sat["backlog_at_last_send"] > 2 * offered_rate)
        print("\n## Saturation check (sent - delivered backlog over time)")
        print(f"  representative replica: node-{rep}")
        print(f"  peak backlog (max undelivered):   {sat['max_backlog']:6d} msgs")
        print(f"  backlog at last send:             {sat['backlog_at_last_send']:6d} msgs"
              f"  (~{sat['backlog_at_last_send'] / offered_rate:.1f}s of offered load)")
        print(f"  backlog growth while sending:     {sat['slope']:+6.2f} msgs/s")
        if saturated:
            print("  verdict: SATURATED — the THROUGHPUT above is the system's sustained")
            print("           capacity, below the offered load. Latency grows the longer")
            print("           the run sends.")
        else:
            print("  verdict: not saturated — the system kept up, so the THROUGHPUT")
            print("           above equals the offered load (it says nothing about")
            print("           capacity; raise --desired-rate until this saturates).")

    print("\n## Latency")
    e2e = []
    e2e_vals = []
    warmup_excluded = 0
    if sends:
        latency_mode = "end-to-end (client broadcast -> replica deliver)"
        missing_send = 0
        for idx in honest:
            dtimes = replicas[idx][0]
            for bid, dt in dtimes.items():
                st = sends.get(bid)
                if st is None:
                    missing_send += 1
                    continue
                # Drop messages broadcast during the warmup window: their
                # end-to-end time includes one-time connection/send-queue
                # warmup, not steady-state protocol latency.
                if win_lo is not None and st < win_lo:
                    warmup_excluded += 1
                    continue
                lat_ms = (dt - st) * 1000.0
                if lat_ms < 0:
                    continue
                e2e.append((idx, bid, lat_ms))
                e2e_vals.append(lat_ms)
        print(f"  mode: {latency_mode}")
        print(f"  client send timestamps found: {len(sends)}")
        if missing_send:
            print(f"  WARNING: {missing_send} delivered messages had no matching "
                  f"[BROADCAST] send time (excluded)")
    else:
        latency_mode = "replica-side (first SEND received -> deliver); no client " \
                       "[BROADCAST] lines found"
        lat_by_bid, _epoch = parse_replica_side_latency(logs_dir)
        # No send times here; approximate the warmup cutoff with the
        # representative replica's delivery times.
        rep = max(honest, key=lambda i: len(replicas[i][1]))
        rep_deliv = replicas[rep][0]
        d_cutoff = (replicas[rep][1][0] + warmup_s) if replicas[rep][1] else None
        for bid, lat_ms in lat_by_bid.items():
            dt = rep_deliv.get(bid)
            if d_cutoff is not None and dt is not None and dt < d_cutoff:
                warmup_excluded += 1
                continue
            e2e.append((-1, bid, lat_ms))
            e2e_vals.append(lat_ms)
        print(f"  mode: {latency_mode}")
        print("  NOTE: rebuild + re-run to get true end-to-end latency "
              "(client now logs [BROADCAST]).")
    if warmup_excluded:
        print(f"  warmup: excluded {warmup_excluded} messages from the first "
              f"{warmup_s:.0f}s of the run")

    if e2e_vals:
        pc = percentiles(e2e_vals, [50, 90, 95, 99])
        print(f"  samples : {len(e2e_vals)}")
        print(f"  mean    : {statistics.mean(e2e_vals):10.2f} ms")
        print(f"  p50     : {pc[50]:10.2f} ms")
        print(f"  p90     : {pc[90]:10.2f} ms")
        print(f"  p95     : {pc[95]:10.2f} ms")
        print(f"  p99     : {pc[99]:10.2f} ms")
        print(f"  min/max : {min(e2e_vals):.2f} / {max(e2e_vals):.2f} ms")
    else:
        print("  no latency samples")

    if args.csv:
        out_dir = args.out_dir or os.path.join(args.run, "analysis")
        os.makedirs(out_dir, exist_ok=True)

        lat_csv = os.path.join(out_dir, "latency_per_message.csv")
        with open(lat_csv, "w") as fh:
            fh.write("replica,bid,latency_ms\n")
            for idx, bid, lat in e2e:
                fh.write(f"{idx},{bid},{lat:.3f}\n")

        t0 = min(replicas[idx][1][0] for idx in honest if replicas[idx][1])
        series = {idx: per_second_series(replicas[idx][1], t0) for idx in honest}
        max_sec = max((max(s) for s in series.values() if s), default=0)
        ts_csv = os.path.join(out_dir, "throughput_timeseries.csv")
        with open(ts_csv, "w") as fh:
            fh.write("second," + ",".join(f"node-{i}" for i in honest) + ",median\n")
            for sec in range(max_sec + 1):
                row = [series[i].get(sec, 0) for i in honest]
                fh.write(f"{sec}," + ",".join(str(x) for x in row) +
                         f",{statistics.median(row):.1f}\n")

        print(f"\nWrote {lat_csv}")
        print(f"Wrote {ts_csv}")

        # Saturation time series: cumulative sent vs delivered and the backlog.
        if sat is not None:
            bl_csv = os.path.join(out_dir, "backlog_timeseries.csv")
            with open(bl_csv, "w") as fh:
                fh.write("second,cum_sent,cum_delivered,backlog\n")
                for s in range(len(sat["backlog"])):
                    fh.write(f"{s},{sat['cum_sent'][s]},{sat['cum_delivered'][s]},"
                             f"{sat['backlog'][s]}\n")
            print(f"Wrote {bl_csv}")

    print()


if __name__ == "__main__":
    main()
