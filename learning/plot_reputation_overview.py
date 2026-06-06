#!/usr/bin/env python3
"""Reputation-overview figure for Performance Evaluation (PE.2).

Overlays the faulty-process reputation of all five trust experiments on a
single axis against a shaded band spanning the correct processes, so the
whole reputation story fits in one column-width figure.

Faulty processes are nodes 1, 2, 3 in every run (Byzantine in the four
adversarial runs, honest-but-slow in the control). Correct processes are
nodes 0 and 4-12. Run from repo root:

    learning/.env/bin/python3 learning/plot_reputation_overview.py
"""
import os
import numpy as np
import pandas as pd
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D

RESULTS_DIR = "test/learn/trust_results"
OUT_BASE = os.path.join(RESULTS_DIR, "rep_overview")

FAULTY = [1, 2, 3]
CORRECT = [0, 4, 5, 6, 7, 8, 9, 10, 11, 12]
SWITCH_EPOCH = 10

# (dir, label, color, linestyle, marker) -- Okabe-Ito colorblind-safe palette.
RUNS = [
    ("static_adversary_silent_and_honest_reporting", "Static silent",            "#D55E00", "-",  "o"),
    ("static_adversary_equivocate_with_p_50",        "Static equivocate",        "#E69F00", "-",  "s"),
    ("adaptive_adversary_honest_to_silent",          r"Adaptive $\to$ silent",   "#0072B2", "--", "^"),
    ("adaptive_adversary_honest_to_equivocate",      r"Adaptive $\to$ equivocate","#56B4E9","--", "v"),
    ("static_adversary_honest_and_large_delays",     "Honest-but-slow",          "#009E73", ":",  "D"),
]


def load(run_dir):
    return pd.read_csv(os.path.join(RESULTS_DIR, run_dir, "data", "trust_scores.csv"))


def main():
    # Correct-process band: pool node 0,4-12 across all runs, per epoch.
    correct_by_epoch = {}
    for run_dir, *_ in RUNS:
        df = load(run_dir)
        for _, row in df.iterrows():
            e = int(row["epoch"])
            correct_by_epoch.setdefault(e, []).extend(
                float(row[f"node_{i}"]) for i in CORRECT
            )
    epochs = sorted(correct_by_epoch)
    lo = [np.percentile(correct_by_epoch[e], 10) for e in epochs]
    hi = [np.percentile(correct_by_epoch[e], 90) for e in epochs]
    med = [np.median(correct_by_epoch[e]) for e in epochs]

    fig, ax = plt.subplots(figsize=(3.5, 2.6))

    ax.fill_between(epochs, lo, hi, color="0.75", alpha=0.45, linewidth=0, zorder=1)
    ax.plot(epochs, med, color="0.45", linewidth=1.0, linestyle="-", zorder=2)

    for run_dir, label, color, ls, mk in RUNS:
        df = load(run_dir).sort_values("epoch")
        e = df["epoch"].to_numpy()
        faulty_mean = df[[f"node_{i}" for i in FAULTY]].mean(axis=1).to_numpy()
        ax.plot(e, faulty_mean, color=color, linestyle=ls, linewidth=1.6,
                marker=mk, markersize=3.2, markevery=3, zorder=4, label=label)

    ax.axvline(SWITCH_EPOCH, color="0.3", linewidth=0.8, linestyle=(0, (1, 1)), zorder=3)
    ax.annotate("adaptive\nswitch", xy=(SWITCH_EPOCH, 0.13), xytext=(SWITCH_EPOCH + 0.4, 0.13),
                fontsize=6.5, color="0.3", va="center")

    ax.set_xlim(0, 29)
    ax.set_ylim(0, 1.02)
    ax.set_xlabel("Epoch", fontsize=8)
    ax.set_ylabel(r"Reputation $\rho$", fontsize=8)
    ax.tick_params(labelsize=7)
    ax.grid(True, linewidth=0.3, alpha=0.4)

    band_handle = plt.Rectangle((0, 0), 1, 1, fc="0.75", alpha=0.45, ec="none")
    handles, labels = ax.get_legend_handles_labels()
    handles = [band_handle] + handles
    labels = ["Correct band (10–90%)"] + labels
    ax.legend(handles, labels, fontsize=6.2, loc="center right",
              bbox_to_anchor=(0.995, 0.30), framealpha=0.92, handlelength=2.2,
              borderpad=0.4, labelspacing=0.3)

    fig.tight_layout(pad=0.3)
    for ext in ("pdf", "png", "svg"):
        fig.savefig(f"{OUT_BASE}.{ext}", bbox_inches="tight", dpi=300)
    print(f"wrote {OUT_BASE}.pdf / .png / .svg")


if __name__ == "__main__":
    main()
