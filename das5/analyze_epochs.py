#!/usr/bin/env python3
"""Per-time-window throughput and end-to-end latency for an OptiBRB DAS5 run.

Complements analyze_results.py (one aggregate number per run): this script
bins the same raw data into fixed wall-clock windows ("epochs" of --bin-s
seconds, default 10) so that runs with time-varying behavior — e.g. Byzantine
processes being excluded from committees mid-run — show their performance
trajectory over time. Binning by wall clock (not by protocol epochs) keeps
the metric protocol-agnostic, so OptiBRB, Bracha, and Bonomi runs under the
same offered load are directly comparable window by window.

t=0 is the earliest client "[BROADCAST]" line. Per window and per honest
node we compute:
  * delivered throughput = deliveries whose delivery timestamp falls in the
    window / window length;
  * end-to-end latency percentiles over those deliveries, send timestamps
    taken from the clients' "[BROADCAST] bid=" lines (DAS5 nodes are
    NTP-synced; see analyze_results.py).
Across honest nodes we report the median (and min/max span). The offered
load per window (client sends per second) is reported alongside, so
delivered-vs-offered divergence (backlog growth, message loss) is visible.

Usage:
    python3 das5/analyze_epochs.py das5_runs/<job_id> --byz-nodes 1,2,3 --csv
Only the Python standard library is used. Works on a still-running job.
"""

import argparse
import glob
import os
import re
import statistics
import sys
from array import array

TS_RE = re.compile(r"^(\d{2}):(\d{2}):(\d{2})\.(\d+)")
DELIVER_RE = re.compile(r"bid=([^>]+)> was delivered")
BROADCAST_RE = re.compile(r"\[BROADCAST\] bid=(\S+)")

PCTS = (50, 90, 95, 99)


def parse_ts(line):
    m = TS_RE.match(line)
    if not m:
        return None
    h, mn, s, frac = m.groups()
    return int(h) * 3600 + int(mn) * 60 + int(s) + float("0." + frac)


def unwrap(t, prev):
    """Undo a midnight wrap: timestamps are HH:MM:SS within a day."""
    if prev is not None and t < prev - 1.0:
        return t + 86400.0
    return t


def percentile(sorted_vals, p):
    n = len(sorted_vals)
    if n == 0:
        return float("nan")
    if n == 1:
        return sorted_vals[0]
    rank = (p / 100.0) * (n - 1)
    lo = int(rank)
    hi = min(lo + 1, n - 1)
    return sorted_vals[lo] + (rank - lo) * (sorted_vals[hi] - sorted_vals[lo])


def resolve_logs_dir(path):
    if os.path.isdir(os.path.join(path, "logs")):
        return os.path.join(path, "logs")
    return path


def parse_client_sends(logs_dir):
    """{bid: send_ts} merged across all client-*.log files."""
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
                ts = unwrap(ts, prev)
                prev = ts
                m = BROADCAST_RE.search(line)
                if m:
                    sends[m.group(1)] = ts
    return sends


def analyze_node(path, t0, bin_s, sends):
    """Stream one replica log; return {window: stats-dict} for that node."""
    wins = {}  # window index -> dict(count, last_ts, lats=array('d'))
    prev_ts = None
    negative = 0
    unmatched = 0
    early = 0
    with open(path, errors="replace") as fh:
        for line in fh:
            if "was delivered" not in line:
                continue
            ts = parse_ts(line)
            if ts is None:
                continue
            ts = unwrap(ts, prev_ts)
            prev_ts = ts
            m = DELIVER_RE.search(line)
            if not m:
                continue
            if ts < t0:
                early += 1
                continue
            win = int((ts - t0) / bin_s)
            w = wins.get(win)
            if w is None:
                w = {"count": 0, "last_ts": ts, "lats": array("d")}
                wins[win] = w
            w["count"] += 1
            w["last_ts"] = ts
            send_ts = sends.get(m.group(1))
            if send_ts is None:
                unmatched += 1
                continue
            lat_ms = (ts - send_ts) * 1000.0
            if lat_ms < 0:
                negative += 1
                continue
            w["lats"].append(lat_ms)

    out = {}
    last_win = max(wins) if wins else -1
    for win in sorted(wins):
        w = wins[win]
        # The node's final window is usually cut short (SLURM kill): use the
        # observed span so its throughput isn't underestimated.
        if win == last_win:
            span = w["last_ts"] - (t0 + win * bin_s)
            dur = span if span > 0.5 else bin_s
            partial = 1 if span < 0.95 * bin_s else 0
        else:
            dur = bin_s
            partial = 0
        lats = sorted(w["lats"])
        stats = {
            "count": w["count"],
            "throughput": w["count"] / dur,
            "partial": partial,
            "lat_n": len(lats),
            "lat_mean": statistics.fmean(lats) if lats else float("nan"),
        }
        for p in PCTS:
            stats[f"p{p}"] = percentile(lats, p)
        out[win] = stats
    if negative or unmatched or early:
        print(f"  [warn] {os.path.basename(path)}: {unmatched} deliveries without a "
              f"client send timestamp, {negative} negative latencies, "
              f"{early} before t0 (skipped)", file=sys.stderr)
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("run_dir", help="das5_runs/<job_id> or its logs/ dir")
    ap.add_argument("--byz-nodes", default="",
                    help="comma-separated replica indices to exclude (e.g. 1,2,3)")
    ap.add_argument("--bin-s", type=float, default=10.0,
                    help="window length in seconds (default: 10)")
    ap.add_argument("--csv", action="store_true",
                    help="write <run_dir>/analysis/epochs.csv")
    args = ap.parse_args()

    logs_dir = resolve_logs_dir(args.run_dir)
    byz = {int(x) for x in args.byz_nodes.split(",") if x != ""}
    bin_s = args.bin_s

    print("parsing client send timestamps...")
    sends = parse_client_sends(logs_dir)
    print(f"  {len(sends)} broadcast ids")
    if not sends:
        print("ERROR: no [BROADCAST] lines found in client logs", file=sys.stderr)
        return 1
    t0 = min(sends.values())

    # Offered load per window (client sends per second).
    offered = {}
    for ts in sends.values():
        win = int((ts - t0) / bin_s)
        offered[win] = offered.get(win, 0) + 1

    node_logs = sorted(glob.glob(os.path.join(logs_dir, "node-*.log")),
                       key=lambda p: int(re.search(r"node-(\d+)\.log$", p).group(1)))
    per_node = {}
    for path in node_logs:
        idx = int(re.search(r"node-(\d+)\.log$", path).group(1))
        if idx in byz:
            continue
        print(f"parsing node-{idx}...")
        per_node[idx] = analyze_node(path, t0, bin_s, sends)

    if not per_node:
        print("ERROR: no honest node logs found", file=sys.stderr)
        return 1

    all_wins = sorted({w for stats in per_node.values() for w in stats})
    header = ["epoch", "t_start_s", "offered_msg_s", "throughput_msg_s",
              "thr_min", "thr_max", "p50_ms", "p95_ms", "p95_min", "p95_max",
              "p90_ms", "p99_ms", "mean_ms", "lat_samples", "nodes", "partial"]
    rows = []
    for win in all_wins:
        node_stats = [per_node[i][win] for i in per_node if win in per_node[i]]
        thr = sorted(s["throughput"] for s in node_stats)
        p95 = sorted(s["p95"] for s in node_stats)
        row = {
            "epoch": win,
            "t_start_s": round(win * bin_s, 1),
            "offered_msg_s": round(offered.get(win, 0) / bin_s, 1),
            "throughput_msg_s": round(statistics.median(thr), 1),
            "thr_min": round(thr[0], 1),
            "thr_max": round(thr[-1], 1),
            "p50_ms": round(statistics.median(s["p50"] for s in node_stats), 3),
            "p95_ms": round(statistics.median(p95), 3),
            "p95_min": round(p95[0], 3),
            "p95_max": round(p95[-1], 3),
            "p90_ms": round(statistics.median(s["p90"] for s in node_stats), 3),
            "p99_ms": round(statistics.median(s["p99"] for s in node_stats), 3),
            "mean_ms": round(statistics.median(s["lat_mean"] for s in node_stats), 3),
            "lat_samples": sum(s["lat_n"] for s in node_stats),
            "nodes": len(node_stats),
            "partial": max(s["partial"] for s in node_stats),
        }
        rows.append(row)

    fmt = ("{epoch:>5} {t_start_s:>9} {offered_msg_s:>11} {throughput_msg_s:>12} "
           "{p50_ms:>10} {p95_ms:>10} {p99_ms:>10} {nodes:>5} {partial:>7}")
    print()
    print(fmt.format(epoch="epoch", t_start_s="t_start_s", offered_msg_s="offered/s",
                     throughput_msg_s="thr_msg/s", p50_ms="p50_ms", p95_ms="p95_ms",
                     p99_ms="p99_ms", nodes="nodes", partial="partial"))
    for row in rows:
        print(fmt.format(**row))

    if args.csv:
        base = args.run_dir
        if os.path.basename(os.path.normpath(base)) == "logs":
            base = os.path.dirname(os.path.normpath(base))
        out_dir = os.path.join(base, "analysis")
        os.makedirs(out_dir, exist_ok=True)
        out_path = os.path.join(out_dir, "epochs.csv")
        with open(out_path, "w") as fh:
            fh.write(",".join(header) + "\n")
            for row in rows:
                fh.write(",".join(str(row[h]) for h in header) + "\n")
        print(f"\nwrote {out_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
