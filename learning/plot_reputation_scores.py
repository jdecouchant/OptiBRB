#!/usr/bin/env python3
"""Per-node reputation score, per epoch, for up to three OptiBRB log files.

Each input file is the stdout/`*_optibrb.out` log of one experiment. It
contains repeated blocks like:

    [summary] Reputation (mu) matrix [row=observer, col=target] at epoch 10:
              node- 0  node- 1  ...  node-12
      proc-0:  0.9557   0.0657  ...   0.9248
      proc-1:  0.9556   0.0657  ...   0.9241
      ...

For each epoch, the score of node j is the mean of column j across all
proc-i rows, excluding the byzantine observers passed via --byz (those
processes' judgement is not trusted, so they're dropped from the average --
the columns/nodes themselves are still scored and plotted).

The figure has one subplot per input file (side by side, same row), one
line per node colored consistently across subplots, byzantine nodes drawn
with a dash-dot line, and a single shared legend.

Usage:
    learning/.env/bin/python3 learning/plot_reputation_scores.py \\
        run1_optibrb.out run2_optibrb.out run3_optibrb.out \\
        --byz 1,2,3 --labels "Static silent,Static equivocate,Adaptive" \\
        --attack-epoch 10 --out reputation_scores.png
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

HEADER_RE = re.compile(r"\[summary\] Reputation \(mu\) matrix.*at epoch (\d+):")
PROC_RE = re.compile(r"^\s*proc-(\d+):\s*(.+)$")


def parse_file(path):
    """Return {epoch: matrix} with matrix[i, j] = reputation of node j as seen by proc i."""
    lines = Path(path).read_text().splitlines()
    epochs = {}
    i = 0
    n = len(lines)
    while i < n:
        m = HEADER_RE.search(lines[i])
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
        sys.exit(f"{path}: found no 'Reputation (mu) matrix' blocks")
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
    ap.add_argument("files", nargs=3, help="three OptiBRB log files, one per experiment")
    ap.add_argument("--byz", required=True, help="comma-separated byzantine process indices, e.g. 1,2,3")
    ap.add_argument("--labels", default=None, help="comma-separated subplot titles (default: file names)")
    ap.add_argument("--attack-epoch", type=int, default=None,
                    help="epoch at which byzantine behavior switches on")
    ap.add_argument("--out", default="reputation_scores.pdf", help="output image path")
    args = ap.parse_args(argv)

    byz = {int(x) for x in args.byz.split(",")}
    labels = args.labels.split(",") if args.labels else [Path(f).stem for f in args.files]
    if len(labels) != 3:
        sys.exit("--labels must have exactly 3 comma-separated entries")

    fig, axes = plt.subplots(1, 3, figsize=(15, 4.5), sharey=True)
    colors = plt.cm.tab20(np.linspace(0, 1, 20))

    byz_handles, byz_labels = [], []
    honest_handles, honest_labels = [], []
    seen_nodes = set()
    for ax, file, label in zip(axes, args.files, labels):
        epochs = parse_file(file)
        sorted_epochs, data = compute_scores(epochs, byz)
        n_nodes = data.shape[1]
        for node in range(n_nodes):
            is_byz = node in byz
            line, = ax.plot(
                sorted_epochs, data[:, node],
                color=colors[node % len(colors)],
                linestyle="--" if is_byz else "-",
                linewidth=3.0,
                label=f"p{node}",
            )
            if node not in seen_nodes:
                seen_nodes.add(node)
                (byz_handles if is_byz else honest_handles).append(line)
                (byz_labels if is_byz else honest_labels).append(f"p{node}")
        ax.set_title(label, fontsize=14)
        ax.set_xlabel("Epoch", fontsize=14)
        ax.tick_params(labelsize=14)
        ax.grid(True, alpha=0.3)
        if args.attack_epoch is not None:
            ax.axvline(args.attack_epoch, color="#52514e", ls="--", lw=1)

    axes[0].set_ylabel("Reputation score", fontsize=14)

    if args.attack_epoch is not None:
        ylo, _ = axes[0].get_ylim()
        axes[0].annotate("attack starts", xy=(args.attack_epoch, ylo + 0.05),
                         xytext=(args.attack_epoch + 0.6, ylo + 0.05),
                         fontsize=12, color="#52514e")

    blank = Line2D([], [], linestyle="None", marker="None")
    fig.legend([blank] + byz_handles, ["Byzantine Processes:"] + byz_labels,
               loc="upper center", ncol=len(byz_handles) + 1,
               bbox_to_anchor=(0.5, 0.99), fontsize=14, frameon=True, handlelength=1.5)
    fig.legend([blank] + honest_handles, ["Honest Processes:"] + honest_labels,
               loc="upper center", ncol=len(honest_handles) + 1,
               bbox_to_anchor=(0.5, 0.91), fontsize=14, frameon=True, handlelength=1.5)
    fig.tight_layout(rect=(0, 0, 1, 0.83))
    fig.savefig(args.out, dpi=150, bbox_inches="tight")
    print(f"Wrote {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
