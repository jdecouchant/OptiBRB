#!/usr/bin/env python3
"""Extract and persist everything needed from a run's logs BEFORE deleting them.

The raw logs/ directory of a throughput run is huge and gets deleted after the
run is analyzed. This script distills it into a small self-contained
<run_dir>/summary/ directory that preserves every measurement needed to
compare the run against other protocols later:

  meta.json                     run configuration parsed from the SLURM .out
                                header + extraction provenance (git commit,
                                byz nodes used, warnings).
  windows_1s.csv                per-1s-window offered load, delivered
  windows_10s.csv               throughput (median/min/max across honest
                                nodes) and latency percentiles — same columns
                                as analyze_epochs.py's epochs.csv.
  per_node_windows_1s.csv       the same, but one row per (node, window) and
  per_node_windows_10s.csv      including Byzantine nodes (is_byz column), so
                                cross-node aggregation choices can be
                                revisited after the logs are gone.
  latency_hist_10s.csv          pooled honest-node latency histogram per 10s
                                window (log-spaced bins, 0.1 ms .. 1000 s) —
                                enables latency CDFs per phase of the run.
  aggregate.txt                 full stdout of analyze_results.py (overall
                                throughput, saturation check, message loss,
                                end-to-end latency percentiles).
  trust_scores.csv              copied from learning/ if present (tiny).

Latency semantics match analyze_epochs.py: end-to-end from the client's
[BROADCAST] line to each node's delivery line, t=0 at the earliest broadcast,
windows binned by delivery timestamp, last window scaled by its observed span.

Usage:
    python3 das5/save_run_summary.py das5_runs/<job_id> --byz-nodes 1,2,3
Only the Python standard library is used. Refuses to overwrite an existing
summary/ unless --force is given.
"""

import argparse
import glob
import json
import math
import os
import re
import shutil
import statistics
import subprocess
import sys
from array import array
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from analyze_epochs import (  # noqa: E402  (trusted, previously used parser)
    DELIVER_RE,
    PCTS,
    parse_client_sends,
    parse_ts,
    percentile,
    resolve_logs_dir,
    unwrap,
)

BASE_BIN_S = 1.0          # finest granularity; coarser bins merge these
BINS_S = (1, 10)          # window lengths written out (must be multiples of BASE_BIN_S)
HIST_BIN_S = 10           # granularity of the pooled latency histogram
# Log-spaced histogram edges: 0.1 ms .. 1000 s, 12 bins per decade.
HIST_EDGES_MS = [10 ** (e / 12.0) for e in range(-12, 12 * 6 + 1)]


def parse_node_windows(path, t0, sends):
    """One streaming pass over a replica log at BASE_BIN_S granularity.

    Returns ({win: {"count", "last_ts", "lats"}}, warnings_dict). Latencies in ms.
    """
    wins = {}
    prev_ts = None
    negative = unmatched = early = 0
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
            win = int((ts - t0) / BASE_BIN_S)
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
    return wins, {"negative": negative, "unmatched": unmatched, "early": early}


def merge_to_bin(base_wins, bin_s, t0):
    """Merge BASE_BIN_S windows into bin_s windows; compute per-window stats."""
    factor = int(round(bin_s / BASE_BIN_S))
    merged = {}
    for bwin, w in base_wins.items():
        win = bwin // factor
        m = merged.get(win)
        if m is None:
            m = {"count": 0, "last_ts": w["last_ts"], "lats": []}
            merged[win] = m
        m["count"] += w["count"]
        m["last_ts"] = max(m["last_ts"], w["last_ts"])
        m["lats"].append(w["lats"])

    out = {}
    last_win = max(merged) if merged else -1
    for win, m in merged.items():
        lats = sorted(x for chunk in m["lats"] for x in chunk)
        # Same last-window handling as analyze_epochs.py: the final window is
        # usually cut short (SLURM kill / clients stopping), so use the
        # observed span to avoid underestimating its throughput.
        if win == last_win:
            span = m["last_ts"] - (t0 + win * bin_s)
            dur = span if span > 0.5 else bin_s
            partial = 1 if span < 0.95 * bin_s else 0
        else:
            dur = bin_s
            partial = 0
        stats = {
            "count": m["count"],
            "throughput": m["count"] / dur,
            "partial": partial,
            "lat_n": len(lats),
            "lat_mean": statistics.fmean(lats) if lats else float("nan"),
        }
        for p in PCTS:
            stats[f"p{p}"] = percentile(lats, p)
        stats["_sorted_lats"] = lats  # consumed by the histogram, then dropped
        out[win] = stats
    return out


def hist_counts(sorted_lats):
    """Counts per HIST_EDGES_MS bin (len = len(edges)+1; first=underflow, last=overflow)."""
    counts = [0] * (len(HIST_EDGES_MS) + 1)
    i = 0
    n = len(sorted_lats)
    for b, edge in enumerate(HIST_EDGES_MS):
        start = i
        while i < n and sorted_lats[i] < edge:
            i += 1
        counts[b] += i - start
    counts[len(HIST_EDGES_MS)] = n - i
    return counts


def parse_meta(run_dir):
    """Best-effort parse of the launch.sh header in the SLURM .out file."""
    meta = {}
    outs = sorted(glob.glob(os.path.join(run_dir, "*_*.out")))
    if not outs:
        return meta, None
    out_path = outs[0]
    header_lines = []
    patterns = {
        "protocol": re.compile(r"=== DAS5 launch \(protocol=(\S+)\)"),
        "job_id": re.compile(r"Job ID\s*:\s*(\S+)"),
        "n_f": re.compile(r"N\s*:\s*(\d+)\s+F=(\d+)"),
        "byz": re.compile(r"Byz nodes\s*:\s*\[([^\]]*)\]\s+type=(\S+)"),
        "rate": re.compile(r"Rate\s*:\s*desired=(\d+) msg/s total → ([\d.]+) ms/msg"),
        "config": re.compile(r"Config\s*:\s*(.*)"),
        "adaptive": re.compile(r"Adaptive\s*:\s*switch at epoch (\d+) → (\S+)"),
    }
    with open(out_path, errors="replace") as fh:
        for _ in range(40):  # header is in the first few lines
            line = fh.readline()
            if not line:
                break
            header_lines.append(line.rstrip("\n"))
            if m := patterns["protocol"].search(line):
                meta["protocol"] = m.group(1)
            elif m := patterns["job_id"].search(line):
                meta["job_id"] = m.group(1)
            elif m := patterns["n_f"].search(line):
                meta["n"], meta["f"] = int(m.group(1)), int(m.group(2))
            elif m := patterns["byz"].search(line):
                meta["byz_nodes_configured"] = [int(x) for x in m.group(1).split()]
                meta["byz_type"] = m.group(2)
            elif m := patterns["rate"].search(line):
                meta["desired_rate_msg_s"] = int(m.group(1))
                meta["broadcast_interval_ms"] = float(m.group(2))
            elif m := patterns["config"].search(line):
                for kv in m.group(1).split():
                    if "=" in kv:
                        k, v = kv.split("=", 1)
                        meta[k] = v
            elif m := patterns["adaptive"].search(line):
                meta["switch_epoch"] = int(m.group(1))
                meta["switched_byz_type"] = m.group(2)
    meta["out_header"] = header_lines[:12]
    return meta, out_path


AGG_HEADER = ["epoch", "t_start_s", "offered_msg_s", "throughput_msg_s",
              "thr_min", "thr_max", "p50_ms", "p95_ms", "p95_min", "p95_max",
              "p90_ms", "p99_ms", "mean_ms", "lat_samples", "nodes", "partial"]
PER_NODE_HEADER = ["node", "is_byz", "epoch", "t_start_s", "count",
                   "throughput_msg_s", "p50_ms", "p90_ms", "p95_ms", "p99_ms",
                   "mean_ms", "lat_samples", "partial"]


def fmt(x, nd=3):
    if isinstance(x, float):
        return "nan" if math.isnan(x) else str(round(x, nd))
    return str(x)


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("run_dir", help="das5_runs/<job_id>")
    ap.add_argument("--byz-nodes", default="",
                    help="comma-separated replica indices to exclude from honest "
                         "aggregates (still written to the per-node CSVs)")
    ap.add_argument("--force", action="store_true",
                    help="overwrite an existing summary/ directory")
    ap.add_argument("--skip-aggregate", action="store_true",
                    help="skip the analyze_results.py pass (aggregate.txt)")
    args = ap.parse_args()

    run_dir = os.path.normpath(args.run_dir)
    logs_dir = resolve_logs_dir(run_dir)
    byz = {int(x) for x in args.byz_nodes.split(",") if x != ""}

    summary_dir = os.path.join(run_dir, "summary")
    if os.path.exists(summary_dir) and not args.force:
        print(f"ERROR: {summary_dir} already exists (use --force to overwrite)",
              file=sys.stderr)
        return 1

    node_logs = sorted(glob.glob(os.path.join(logs_dir, "node-*.log")),
                       key=lambda p: int(re.search(r"node-(\d+)\.log$", p).group(1)))
    client_logs = glob.glob(os.path.join(logs_dir, "client-*.log"))
    if not node_logs or not client_logs:
        print(f"ERROR: {logs_dir} has {len(node_logs)} node logs and "
              f"{len(client_logs)} client logs — nothing to extract. "
              "Did the logs already get deleted?", file=sys.stderr)
        return 1

    meta, out_path = parse_meta(run_dir)
    configured = set(meta.get("byz_nodes_configured", []))
    if meta.get("byz_type", "none") != "none" and configured and byz != configured:
        print(f"WARNING: --byz-nodes={sorted(byz)} but the run was configured "
              f"with byz nodes {sorted(configured)} (type={meta.get('byz_type')})",
              file=sys.stderr)

    print("parsing client send timestamps...")
    sends = parse_client_sends(logs_dir)
    print(f"  {len(sends)} broadcast ids")
    if not sends:
        print("ERROR: no [BROADCAST] lines found in client logs — refusing to "
              "write a summary without latency data", file=sys.stderr)
        return 1
    t0 = min(sends.values())

    # Offered load per base window (client sends per second).
    offered_base = {}
    for ts in sends.values():
        win = int((ts - t0) / BASE_BIN_S)
        offered_base[win] = offered_base.get(win, 0) + 1

    # Per node: one pass over the log, then stats at every requested bin size.
    per_node_stats = {b: {} for b in BINS_S}   # bin -> node -> win -> stats
    hist_per_win = {}                          # win(HIST_BIN_S) -> counts (honest, pooled)
    node_warnings = {}
    for path in node_logs:
        idx = int(re.search(r"node-(\d+)\.log$", path).group(1))
        print(f"parsing node-{idx}...")
        base_wins, warn = parse_node_windows(path, t0, sends)
        if any(warn.values()):
            node_warnings[f"node-{idx}"] = warn
            print(f"  [warn] node-{idx}: {warn['unmatched']} deliveries without a "
                  f"client send timestamp, {warn['negative']} negative latencies, "
                  f"{warn['early']} before t0 (skipped)", file=sys.stderr)
        for b in BINS_S:
            stats = merge_to_bin(base_wins, float(b), t0)
            if b == HIST_BIN_S and idx not in byz:
                for win, s in stats.items():
                    counts = hist_counts(s["_sorted_lats"])
                    acc = hist_per_win.get(win)
                    if acc is None:
                        hist_per_win[win] = counts
                    else:
                        hist_per_win[win] = [a + c for a, c in zip(acc, counts)]
            for s in stats.values():
                del s["_sorted_lats"]
            per_node_stats[b][idx] = stats
        del base_wins

    os.makedirs(summary_dir, exist_ok=True)
    written = []

    # Honest-aggregate and per-node window CSVs, per bin size.
    for b in BINS_S:
        nodes = per_node_stats[b]
        honest = {i: s for i, s in nodes.items() if i not in byz}
        if not honest:
            print("ERROR: no honest node logs found", file=sys.stderr)
            return 1
        offered_b = {}
        factor = int(round(b / BASE_BIN_S))
        for bwin, cnt in offered_base.items():
            offered_b[bwin // factor] = offered_b.get(bwin // factor, 0) + cnt

        all_wins = sorted({w for s in honest.values() for w in s})
        agg_path = os.path.join(summary_dir, f"windows_{b}s.csv")
        with open(agg_path, "w") as fh:
            fh.write(",".join(AGG_HEADER) + "\n")
            for win in all_wins:
                ns = [honest[i][win] for i in honest if win in honest[i]]
                thr = sorted(s["throughput"] for s in ns)
                p95 = sorted(s["p95"] for s in ns)
                row = [win, round(win * float(b), 1), round(offered_b.get(win, 0) / b, 1),
                       fmt(statistics.median(thr), 1), fmt(thr[0], 1), fmt(thr[-1], 1),
                       fmt(statistics.median(s["p50"] for s in ns)),
                       fmt(statistics.median(p95)), fmt(p95[0]), fmt(p95[-1]),
                       fmt(statistics.median(s["p90"] for s in ns)),
                       fmt(statistics.median(s["p99"] for s in ns)),
                       fmt(statistics.median(s["lat_mean"] for s in ns)),
                       sum(s["lat_n"] for s in ns), len(ns),
                       max(s["partial"] for s in ns)]
                fh.write(",".join(str(x) for x in row) + "\n")
        written.append(agg_path)

        pn_path = os.path.join(summary_dir, f"per_node_windows_{b}s.csv")
        with open(pn_path, "w") as fh:
            fh.write(",".join(PER_NODE_HEADER) + "\n")
            for idx in sorted(nodes):
                for win in sorted(nodes[idx]):
                    s = nodes[idx][win]
                    row = [idx, int(idx in byz), win, round(win * float(b), 1), s["count"],
                           fmt(s["throughput"], 1), fmt(s["p50"]), fmt(s["p90"]),
                           fmt(s["p95"]), fmt(s["p99"]), fmt(s["lat_mean"]),
                           s["lat_n"], s["partial"]]
                    fh.write(",".join(str(x) for x in row) + "\n")
        written.append(pn_path)

    # Pooled honest latency histogram per HIST_BIN_S window.
    hist_path = os.path.join(summary_dir, f"latency_hist_{HIST_BIN_S}s.csv")
    with open(hist_path, "w") as fh:
        fh.write("epoch,t_start_s,bin_lo_ms,bin_hi_ms,count\n")
        for win in sorted(hist_per_win):
            counts = hist_per_win[win]
            edges = [0.0] + HIST_EDGES_MS + [float("inf")]
            for i, c in enumerate(counts):
                if c == 0:
                    continue
                fh.write(f"{win},{round(win * HIST_BIN_S, 1)},"
                         f"{fmt(edges[i], 6)},{fmt(edges[i + 1], 6)},{c}\n")
    written.append(hist_path)

    # Aggregate whole-run numbers from the existing analyzer.
    if not args.skip_aggregate:
        agg_txt = os.path.join(summary_dir, "aggregate.txt")
        cmd = [sys.executable, os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                            "analyze_results.py"), run_dir]
        if args.byz_nodes:
            cmd += ["--byz-nodes", args.byz_nodes]
        print("running analyze_results.py ...")
        proc = subprocess.run(cmd, capture_output=True, text=True)
        with open(agg_txt, "w") as fh:
            fh.write("$ " + " ".join(cmd) + "\n\n")
            fh.write(proc.stdout)
            if proc.stderr:
                fh.write("\n--- stderr ---\n" + proc.stderr)
        if proc.returncode != 0:
            print(f"  [warn] analyze_results.py exited {proc.returncode} "
                  f"(output kept in {agg_txt})", file=sys.stderr)
        written.append(agg_txt)

    # Small persistent artifacts worth duplicating into the summary.
    ts_src = os.path.join(run_dir, "learning", "trust_scores.csv")
    if os.path.exists(ts_src):
        shutil.copy2(ts_src, os.path.join(summary_dir, "trust_scores.csv"))
        written.append(os.path.join(summary_dir, "trust_scores.csv"))

    # Provenance last, so its presence implies the extraction completed.
    try:
        commit = subprocess.run(["git", "rev-parse", "HEAD"],
                                cwd=os.path.dirname(os.path.abspath(__file__)),
                                capture_output=True, text=True).stdout.strip()
    except OSError:
        commit = ""
    meta.update({
        "extracted_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "extractor_git_commit": commit,
        "byz_nodes_excluded_from_aggregates": sorted(byz),
        "bins_s": list(BINS_S),
        "hist_bin_s": HIST_BIN_S,
        "t0_earliest_broadcast_s": t0,
        "broadcast_ids": len(sends),
        "node_logs": len(node_logs),
        "client_logs": len(client_logs),
        "parse_warnings": node_warnings,
        "slurm_out_file": os.path.basename(out_path) if out_path else None,
    })
    meta_path = os.path.join(summary_dir, "meta.json")
    with open(meta_path, "w") as fh:
        json.dump(meta, fh, indent=2)
    written.append(meta_path)

    print(f"\nsummary written to {summary_dir}/")
    for path in written:
        print(f"  {os.path.basename(path):>28}  {os.path.getsize(path):>10} bytes")
    print("\nSanity-check windows_10s.csv (throughput ≈ offered, latency sane) "
          "BEFORE deleting logs/.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
