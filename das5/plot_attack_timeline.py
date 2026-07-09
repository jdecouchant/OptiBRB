#!/usr/bin/env python3
"""Plot delivered throughput + P95 latency over time for one or more runs.

Reads the summary/windows_<bin>s.csv files produced by save_run_summary.py
(so it works after the raw logs are deleted) and renders the two-panel
comparison figure for the under-attack experiment: panel (a) delivered
throughput vs. time with the offered load as a dashed reference, panel (b)
P95 end-to-end latency vs. time on a log scale. Shaded bands span the
min-max across honest nodes.

Usage:
    learning/.env/bin/python3 das5/plot_attack_timeline.py \
        OptiBRB=das5_runs/204301 Bracha=das5_runs/204302 Bonomi=das5_runs/204303 \
        --out attack_timeline.pdf

Labels containing optibrb/bracha/bonomi (case-insensitive) get a fixed color,
line style and display name each (matching learning/plot_rate_sweep.py), so the
same protocol looks identical across every figure regardless of argument order.
"""

import argparse
import csv
import json
import math
import os
import re
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter

# Colors / line styles / display names shared with learning/plot_rate_sweep.py
# so a protocol looks the same in every figure.
PROTOCOL_COLORS = {"optibrb": "#2a78d6", "bracha": "#eb6834", "bonomi": "#4a3aa7"}
PROTOCOL_LINESTYLES = {"optibrb": "-", "bracha": "--", "bonomi": "-."}
PROTOCOL_LINEWIDTHS = {"optibrb": 3, "bracha": 2, "bonomi": 2}
PROTOCOL_MARKERS = {"optibrb": "o", "bracha": "s", "bonomi": "^"}
PROTOCOL_LABELS = {"optibrb": "OptiBRB", "bracha": "Bracha", "bonomi": "B-BRB"}

FALLBACK_COLORS = ["#2a78d6", "#eb6834", "#4a3aa7", "#CC79A7"]
OFFERED_COLOR = "#8a8a8a"

# All text at 14 pt (matches plot_rate_sweep.py / plot_reputation_scores.py).
FONTSIZE = 14

# The client offers load only after the swarm has finished bootstrapping.
BOOTSTRAP_END_S = 60.0

# 70000 -> "70k" on the throughput axis; 100 -> "100" on the (log) latency axis.
THOUSANDS_FMT = FuncFormatter(lambda x, _pos: f"{x / 1000:g}k" if abs(x) >= 1000 else f"{x:g}")
PLAIN_FMT = FuncFormatter(lambda y, _pos: f"{y:g}")


def style_for(label, used):
    """Return (color, linestyle, linewidth, marker, display_label) for a label."""
    low = label.lower()
    for key in PROTOCOL_COLORS:
        if key in low:
            display = re.sub(key, PROTOCOL_LABELS[key], label, flags=re.IGNORECASE)
            return (PROTOCOL_COLORS[key], PROTOCOL_LINESTYLES[key],
                    PROTOCOL_LINEWIDTHS[key], PROTOCOL_MARKERS[key], display)
    for color in FALLBACK_COLORS:
        if color not in used:
            return (color, "-", 2, "o", label)
    return ("#555555", "-", 2, "o", label)


def load_windows(run_dir, bin_s):
    path = os.path.join(run_dir, "summary", f"windows_{bin_s}s.csv")
    if not os.path.exists(path):
        sys.exit(f"ERROR: {path} not found — run save_run_summary.py on this run first")
    rows = []
    with open(path) as fh:
        for row in csv.DictReader(fh):
            rows.append({k: float(v) if v not in ("", "nan") else float("nan")
                         for k, v in row.items()})
    rows.sort(key=lambda r: r["t_start_s"])
    return rows


def clip_drain(rows, bin_s, drain_s):
    """Keep windows up to the last offered-load window + drain_s. Drops
    far-future artifact windows (e.g. a single out-of-order log line)."""
    offered_ts = [r["t_start_s"] for r in rows if r["offered_msg_s"] > 0]
    if not offered_ts:
        return rows
    cutoff = offered_ts[-1] + bin_s + drain_s
    return [r for r in rows if r["t_start_s"] <= cutoff]


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("runs", nargs="+", metavar="LABEL=RUN_DIR",
                    help="e.g. OptiBRB=das5_runs/204301 (label optional: bare "
                         "run dir uses protocol+job id from summary/meta.json)")
    ap.add_argument("--bin", type=int, default=10, choices=(1, 10),
                    help="window length of the summary CSV to plot (default: 10)")
    ap.add_argument("--out", default="attack_timeline.pdf",
                    help="output file; a .png sibling is written too (default: %(default)s)")
    ap.add_argument("--max-t", type=float, default=None,
                    help="clip the x axis at this many seconds")
    ap.add_argument("--latency-metric", default="p95", choices=("p50", "p95"),
                    help="latency percentile for panel (b); p50 has no "
                         "min-max band in the summary CSV (default: p95)")
    ap.add_argument("--drain-s", type=float, default=60.0,
                    help="keep this many seconds after the last offered-load "
                         "window (default: 60)")
    ap.add_argument("--title", default=None)
    args = ap.parse_args()

    series = []
    used_colors = []
    for spec in args.runs:
        if "=" in spec:
            label, run_dir = spec.split("=", 1)
        else:
            run_dir = spec
            label = os.path.basename(os.path.normpath(spec))
            meta_path = os.path.join(run_dir, "summary", "meta.json")
            if os.path.exists(meta_path):
                with open(meta_path) as fh:
                    meta = json.load(fh)
                label = f"{meta.get('protocol', label)} ({meta.get('job_id', label)})"
        rows = clip_drain(load_windows(run_dir, args.bin), args.bin, args.drain_s)
        if args.max_t is not None:
            rows = [r for r in rows if r["t_start_s"] <= args.max_t]
        color, ls, lw, marker, display = style_for(label, used_colors)
        used_colors.append(color)
        series.append((display, color, ls, lw, marker, rows))

    fig, (ax_thr, ax_lat) = plt.subplots(
        2, 1, sharex=True, figsize=(7.0, 6.2),
        gridspec_kw={"hspace": 0.12},
    )

    # Offered load reference from the first run (all runs offer the same rate).
    ref = series[0][5]
    ax_thr.plot([r["t_start_s"] for r in ref], [r["offered_msg_s"] for r in ref],
                ls="--", lw=1.4, color=OFFERED_COLOR, label="offered load", zorder=2)

    for label, color, ls, lw, marker, rows in series:
        t = [r["t_start_s"] for r in rows]
        ax_thr.plot(t, [r["throughput_msg_s"] for r in rows],
                    lw=lw, ls=ls, color=color, label=label, zorder=3,
                    marker=marker, markersize=5, markeredgecolor="white",
                    markeredgewidth=0.5)
        ax_thr.fill_between(t, [r["thr_min"] for r in rows],
                            [r["thr_max"] for r in rows],
                            color=color, alpha=0.18, lw=0, zorder=1)
        metric = args.latency_metric + "_ms"
        lat = [(r["t_start_s"], r[metric], r.get("p95_min"), r.get("p95_max"))
               for r in rows if not math.isnan(r[metric])]
        ax_lat.plot([x[0] for x in lat], [x[1] for x in lat],
                    lw=lw, ls=ls, color=color, zorder=3,
                    marker=marker, markersize=5, markeredgecolor="white",
                    markeredgewidth=0.5)
        if args.latency_metric == "p95":
            ax_lat.fill_between([x[0] for x in lat], [x[2] for x in lat],
                                [x[3] for x in lat],
                                color=color, alpha=0.18, lw=0, zorder=1)

    # "Bootstrapping ends" marker: the client starts offering load at 60 s.
    for ax in (ax_thr, ax_lat):
        ax.axvline(BOOTSTRAP_END_S, color="#9a9a9a", lw=1.2, ls="--", zorder=1)
    ax_thr.annotate("bootstrapping ends",
                    xy=(BOOTSTRAP_END_S, 1.0), xycoords=("data", "axes fraction"),
                    xytext=(5, -6), textcoords="offset points",
                    ha="left", va="top", fontsize=FONTSIZE - 2, color="#555555",
                    bbox=dict(boxstyle="round,pad=0.3", fc="white",
                              ec="#c9c9c9", lw=0.8))

    ax_thr.set_ylabel("Throughput (msg/s)", fontsize=FONTSIZE, labelpad=8)
    ax_thr.set_ylim(bottom=0)
    ax_thr.yaxis.set_major_formatter(THOUSANDS_FMT)
    ax_lat.set_yscale("log")
    ax_lat.set_ylabel(("Median" if args.latency_metric == "p50" else "P95")
                      + " latency (ms)", fontsize=FONTSIZE, labelpad=8)
    ax_lat.yaxis.set_major_formatter(PLAIN_FMT)
    ax_lat.set_xlabel(f"Duration (s, {args.bin} s windows)", fontsize=FONTSIZE)
    ax_lat.set_xlim(left=0)
    ax_thr.legend(frameon=False, fontsize=FONTSIZE - 2, ncol=min(4, len(series) + 1),
                  loc="lower right")
    for ax in (ax_thr, ax_lat):
        ax.grid(True, color="#e4e4e4", lw=0.6, zorder=0)
        ax.set_axisbelow(True)
        ax.tick_params(labelsize=FONTSIZE)
        for spine in ("top", "right"):
            ax.spines[spine].set_visible(False)
    if args.title:
        ax_thr.set_title(args.title, fontsize=FONTSIZE)

    fig.savefig(args.out, bbox_inches="tight")
    png = os.path.splitext(args.out)[0] + ".png"
    fig.savefig(png, dpi=160, bbox_inches="tight")
    print(f"wrote {args.out} and {png}")


if __name__ == "__main__":
    main()
