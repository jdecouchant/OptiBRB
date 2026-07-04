#!/usr/bin/env python3
"""Merged committee-composition figure across several static-attack runs.

Single-column, two-panel paper figure that condenses the per-run
committee_load plots into one:

  (a) mean committee inclusion rate of the byzantine processes, one line per
      attack, plus the honest mean (averaged across runs — the honest curves
      are near-identical in every run, shown with a min-max band across runs)
  (b) fraction of broadcasts whose optimistic committees contain no byzantine
      process, one line per attack

Usage:
  python3 committee_load_merged_plot.py \
      --run silent:das5_runs/202278 --run equivocate:das5_runs/202279 \
      --run "slow (300 ms):das5_runs/202280" \
      --byz 1,2,3 --n 13 --out das5_runs/committee_load_merged
"""
import argparse
import csv
import glob
import os
import re
from collections import defaultdict

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

OPT_COLS = ["s_send_opt", "s_echo_opt", "s_q_echo_opt"]

# Categorical series colors (fixed order), one per attack.
SERIES = ["#2a78d6", "#1baf7a", "#eda100"]
# Secondary encoding so the attacks are separable without color
# (print / colorblind readers): linestyle + marker per attack.
STYLES = [
    {"ls": "-",  "marker": "o"},
    {"ls": "--", "marker": "s"},
    {"ls": "-.", "marker": "^"},
]
NEUTRAL = "#52514e"
GRID = "#e6e5e1"


def members(bits, n):
    # std::bitset<64>::to_string with bit (63-i) = process i, so the i-th
    # character from the left is process i.
    return {i for i, c in enumerate(bits[:n]) if c == "1"}


def load_epochs(run_dir, n):
    """Return {epoch: {broadcast_id: committee_union}}."""
    epochs = {}
    for path in glob.glob(os.path.join(run_dir, "learning", "latency_*.csv")):
        ep = int(re.search(r"latency_(\d+)\.csv", path).group(1))
        seen = {}
        with open(path) as fh:
            for row in csv.DictReader(fh):
                union = set()
                for col in OPT_COLS:
                    union |= members(row[col], n)
                # every replica reports the same committees; keep one per bid
                seen.setdefault(row["broadcast_id"], union)
        if seen:
            epochs[ep] = seen
    return dict(sorted(epochs.items()))


def run_stats(run_dir, n, byz):
    honest = [p for p in range(n) if p not in byz]
    epochs = load_epochs(run_dir, n)
    if not epochs:
        raise SystemExit(f"no latency_*.csv found under {run_dir}/learning")
    xs, b_mean, h_mean, byz_free = [], [], [], []
    for ep, bcasts in epochs.items():
        nb = len(bcasts)
        counts = defaultdict(int)
        free = 0
        for u in bcasts.values():
            for p in u:
                counts[p] += 1
            free += (len(u & byz) == 0)
        xs.append(ep)
        b_mean.append(sum(counts[p] for p in byz) / len(byz) / nb)
        h_mean.append(sum(counts[p] for p in honest) / len(honest) / nb)
        byz_free.append(free / nb)
    return xs, b_mean, h_mean, byz_free


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run", action="append", required=True,
                    metavar="LABEL:DIR", help="attack label and run dir")
    ap.add_argument("--n", type=int, default=13)
    ap.add_argument("--byz", default="1,2,3")
    ap.add_argument("--attack-epoch", type=int, default=None,
                    help="epoch at which byzantine behavior switches on")
    ap.add_argument("--out", default="committee_load_merged")
    args = ap.parse_args()

    byz = {int(x) for x in args.byz.split(",") if x != ""}
    runs = []
    for spec in args.run:
        label, run_dir = spec.split(":", 1)
        runs.append((label, run_stats(run_dir, args.n, byz)))

    plt.rcParams.update({
        "font.size": 8, "axes.edgecolor": NEUTRAL, "axes.linewidth": 0.8,
        "axes.labelcolor": "#0b0b0b", "xtick.color": NEUTRAL,
        "ytick.color": NEUTRAL, "grid.color": GRID, "grid.linewidth": 0.6,
        "legend.fontsize": 7.5,
    })
    fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(3.4, 3.9), dpi=200,
                                   sharex=True)

    xs = runs[0][1][0]

    # Honest mean across runs (the curves are near-identical): band + one line.
    h_all = [stats[2] for _, stats in runs]
    h_lo = [min(h[i] for h in h_all) for i in range(len(xs))]
    h_hi = [max(h[i] for h in h_all) for i in range(len(xs))]
    h_avg = [sum(h[i] for h in h_all) / len(h_all) for i in range(len(xs))]
    ax1.fill_between(xs, h_lo, h_hi, color=NEUTRAL, alpha=0.15, lw=0)
    ax1.plot(xs, h_avg, color=NEUTRAL, lw=1.4, label="honest (mean, all attacks)")

    for k, (label, (rxs, b_mean, _h, byz_free)) in enumerate(runs):
        st = STYLES[k % len(STYLES)]
        # Stagger markers so overlapping curves stay distinguishable.
        mk = dict(marker=st["marker"], ms=3, markevery=(k, 3))
        ax1.plot(rxs, b_mean, color=SERIES[k], lw=1.6, ls=st["ls"],
                 label=f"byz. ({label})", **mk)
        ax2.plot(rxs, byz_free, color=SERIES[k], lw=1.6, ls=st["ls"],
                 label=label, **mk)

    ax1.set_ylabel("committee inclusion rate")
    ax1.set_ylim(-0.03, 1.03)
    ax1.grid(True, axis="y")
    ax1.legend(frameon=False, loc="center right")
    ax1.set_title("(a) mean committee inclusion", fontsize=8.5)

    ax2.set_xlabel("epoch")
    ax2.set_ylabel("byz-free broadcasts")
    ax2.set_ylim(-0.03, 1.03)
    ax2.grid(True, axis="y")
    ax2.legend(frameon=False, loc="center right")
    ax2.set_title("(b) fraction of byzantine-free broadcasts", fontsize=8.5)

    if args.attack_epoch is not None:
        for ax in (ax1, ax2):
            ax.axvline(args.attack_epoch, color=NEUTRAL, ls=":", lw=1)
        ax1.annotate("attack starts", xy=(args.attack_epoch, 0.06),
                     xytext=(args.attack_epoch - 0.6, 0.06), fontsize=7,
                     color=NEUTRAL, ha="right")

    for ax in (ax1, ax2):
        ax.spines["top"].set_visible(False)
        ax.spines["right"].set_visible(False)

    fig.tight_layout()
    fig.savefig(args.out + ".pdf", bbox_inches="tight")
    print(f"wrote {args.out}.pdf")

    # console summary
    for label, (rxs, b_mean, h_mean, byz_free) in runs:
        print(f"\n[{label}] epoch  byz_mean_incl  honest_mean_incl  byz_free")
        for i, ep in enumerate(rxs):
            print(f"  {ep:5d}  {b_mean[i]:13.3f}  {h_mean[i]:16.3f}"
                  f"  {byz_free[i]:8.3f}")


if __name__ == "__main__":
    main()
