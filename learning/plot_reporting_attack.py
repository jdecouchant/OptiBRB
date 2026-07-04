#!/usr/bin/env python3
"""Two vertically stacked panels for a single OptiBRB run: (a) reputation
score per node/epoch and (b) selection score (reputation * latency) per
node/epoch. Meant for the reporting-attack experiment where one figure with
both metrics is enough.

The input file is the stdout/`*_optibrb.out` log of one experiment,
containing the same `[summary] Reputation (mu) matrix` and
`[summary] Latency score matrix` blocks parsed by plot_reputation_scores.py
and plot_reputation_latency_scores.py.

For each epoch, the score of node j is the mean of column j across all
proc-i rows, excluding the byzantine observers passed via --byz (those
processes' judgement is not trusted, so they're dropped from the average --
the columns/nodes themselves are still scored and plotted).

Usage:
    learning/.env/bin/python3 learning/plot_reporting_attack.py \\
        das5_runs/202305/202305_optibrb.out \\
        --byz 1,2,3 --out reporting_attack_scores.pdf
"""
import argparse
import re
import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
import numpy as np

REPUTATION_HEADER_RE = re.compile(r"\[summary\] Reputation \(mu\) matrix.*at epoch (\d+):")
LATENCY_HEADER_RE = re.compile(r"\[summary\] Latency score matrix.*at epoch (\d+):")
PROC_RE = re.compile(r"^\s*proc-(\d+):\s*(.+)$")


def parse_file(path, header_re):
    """Return {epoch: matrix} with matrix[i, j] = score of node j as seen by proc i."""
    lines = Path(path).read_text().splitlines()
    epochs = {}
    i = 0
    n = len(lines)
    while i < n:
        m = header_re.search(lines[i])
        if not m:
            i += 1
            continue
        epoch = int(m.group(1))
        i += 1
        if i < n and "node-" in lines[i] and "proc-" not in lines[i]:
            i += 1  # skip the "node- 0  node- 1 ..." header row
        rows = []
        while i < n:
            pm = PROC_RE.match(lines[i])
            if not pm:
                break
            proc_idx = int(pm.group(1))
            vals = [float(x) for x in pm.group(2).split()]
            rows.append((proc_idx, vals))
            i += 1
        rows.sort(key=lambda r: r[0])
        epochs[epoch] = np.array([vals for _, vals in rows])
    if not epochs:
        sys.exit(f"{path}: found no matching matrix blocks for {header_re.pattern}")
    return epochs


def compute_scores(epochs, byz):
    """Return (sorted_epochs, data) where data[e, j] = mean over honest observers of node j."""
    sorted_epochs = sorted(epochs)
    n_procs = epochs[sorted_epochs[0]].shape[0]
    keep_rows = [i for i in range(n_procs) if i not in byz]
    data = np.array([epochs[e][keep_rows, :].mean(axis=0) for e in sorted_epochs])
    return sorted_epochs, data


def main(argv):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("file", help="OptiBRB log file of the experiment")
    ap.add_argument("--byz", required=True, help="comma-separated byzantine process indices, e.g. 1,2,3")
    ap.add_argument("--out", default="reporting_attack_scores.pdf", help="output image path")
    args = ap.parse_args(argv)

    byz = {int(x) for x in args.byz.split(",")}

    reputation_epochs = parse_file(args.file, REPUTATION_HEADER_RE)
    latency_epochs = parse_file(args.file, LATENCY_HEADER_RE)
    rep_epochs, rep_data = compute_scores(reputation_epochs, byz)
    lat_epochs, lat_data = compute_scores(latency_epochs, byz)
    if rep_epochs != lat_epochs:
        sys.exit(f"{args.file}: reputation and latency epochs do not match")

    panels = [
        ("(a) Reputation score", rep_data, "Reputation score"),
        ("(b) Selection score", rep_data * lat_data, "Selection score"),
    ]

    fig, axes = plt.subplots(2, 1, figsize=(9, 7.5), sharex=True)
    colors = plt.cm.tab20(np.linspace(0, 1, 20))

    byz_handles, byz_labels = [], []
    honest_handles, honest_labels = [], []
    seen_nodes = set()
    for ax, (title, data, ylabel) in zip(axes, panels):
        n_nodes = data.shape[1]
        for node in range(n_nodes):
            is_byz = node in byz
            line, = ax.plot(
                rep_epochs, data[:, node],
                color=colors[node % len(colors)],
                linestyle="--" if is_byz else "-",
                linewidth=3.0,
                label=f"p{node}",
            )
            if node not in seen_nodes:
                seen_nodes.add(node)
                (byz_handles if is_byz else honest_handles).append(line)
                (byz_labels if is_byz else honest_labels).append(f"p{node}")
        ax.set_title(title, fontsize=14)
        ax.set_ylabel(ylabel, fontsize=14)
        ax.tick_params(labelsize=14)
        ax.grid(True, alpha=0.3)

    axes[-1].set_xlabel("Epoch", fontsize=14)

    blank = Line2D([], [], linestyle="None", marker="None")
    fig.legend([blank] + byz_handles, ["Byzantine Processes:"] + byz_labels,
               loc="upper center", ncol=len(byz_handles) + 1,
               bbox_to_anchor=(0.5, 0.99), fontsize=14, frameon=True,
               handlelength=1.5, columnspacing=1.2)
    # matplotlib fills legends column-by-column; interleave the two display
    # rows so entries read row-wise (label + first half on top, rest below).
    honest_items = [(blank, "Honest Processes:")] + list(zip(honest_handles, honest_labels))
    n_honest_cols = (len(honest_items) + 1) // 2
    while len(honest_items) < 2 * n_honest_cols:
        honest_items.insert(n_honest_cols, (blank, ""))
    row1, row2 = honest_items[:n_honest_cols], honest_items[n_honest_cols:]
    interleaved = [item for pair in zip(row1, row2) for item in pair]
    fig.legend([h for h, _ in interleaved], [l for _, l in interleaved],
               loc="upper center", ncol=n_honest_cols,
               bbox_to_anchor=(0.5, 0.945), fontsize=14, frameon=True,
               handlelength=1.5, columnspacing=1.2)
    fig.tight_layout(rect=(0, 0, 1, 0.86))
    fig.savefig(args.out, dpi=150, bbox_inches="tight")
    print(f"Wrote {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
