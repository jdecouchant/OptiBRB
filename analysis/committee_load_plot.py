#!/usr/bin/env python3
"""Per-epoch committee load of byzantine vs honest processes.

Reads the learning/latency_<epoch>.csv files of a run and, for every epoch,
computes per process the fraction of delivered broadcasts whose optimistic
committees (union of s_send_opt, s_echo_opt, s_q_echo_opt) include that
process. Produces a two-panel paper figure:

  (a) committee inclusion rate per process (byz vs honest) over epochs
  (b) byzantine share of committee slots + fraction of byz-free broadcasts

Usage:
  python3 committee_load_plot.py <run_dir> --byz 1,2,3 --n 13 \
      [--attack-epoch 10] [--out committee_load]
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

HONEST = "#2a78d6"
BYZ = "#e34948"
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


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("run_dir")
    ap.add_argument("--n", type=int, default=13)
    ap.add_argument("--byz", default="1,2,3")
    ap.add_argument("--attack-epoch", type=int, default=None,
                    help="epoch at which byzantine behavior switches on")
    ap.add_argument("--out", default=None,
                    help="output basename (default: <run_dir>/committee_load)")
    args = ap.parse_args()

    byz = {int(x) for x in args.byz.split(",") if x != ""}
    honest = [p for p in range((args.n)) if p not in byz]
    epochs = load_epochs(args.run_dir, args.n)
    if not epochs:
        raise SystemExit(f"no latency_*.csv found under {args.run_dir}/learning")

    xs = list(epochs)
    incl = {p: [] for p in range(args.n)}   # inclusion rate per process
    slot_share, byz_free = [], []
    for ep, bcasts in epochs.items():
        nb = len(bcasts)
        counts = defaultdict(int)
        b_slots = t_slots = free = 0
        for u in bcasts.values():
            for p in u:
                counts[p] += 1
            b = len(u & byz)
            b_slots += b
            t_slots += len(u)
            free += (b == 0)
        for p in range(args.n):
            incl[p].append(counts[p] / nb)
        slot_share.append(b_slots / t_slots)
        byz_free.append(free / nb)

    plt.rcParams.update({
        "font.size": 9, "axes.edgecolor": NEUTRAL, "axes.linewidth": 0.8,
        "axes.labelcolor": "#0b0b0b", "xtick.color": NEUTRAL,
        "ytick.color": NEUTRAL, "grid.color": GRID, "grid.linewidth": 0.6,
    })
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(7.0, 2.6), dpi=200)

    # (a) per-process inclusion rate: faint individual lines, bold group means
    for p in honest:
        ax1.plot(xs, incl[p], color=HONEST, alpha=0.25, lw=0.8, zorder=1)
    for p in byz:
        ax1.plot(xs, incl[p], color=BYZ, alpha=0.35, lw=0.8, zorder=2)
    h_mean = [sum(incl[p][i] for p in honest) / len(honest) for i in range(len(xs))]
    b_mean = [sum(incl[p][i] for p in byz) / len(byz) for i in range(len(xs))]
    ax1.plot(xs, h_mean, color=HONEST, lw=2, marker="o", ms=3,
             markevery=3, label="honest (mean)", zorder=3)
    ax1.plot(xs, b_mean, color=BYZ, lw=2, ls="--", marker="s", ms=3,
             markevery=3, label="byzantine (mean)", zorder=4)
    ax1.set_xlabel("epoch")
    ax1.set_ylabel("committee inclusion rate")
    ax1.set_ylim(-0.03, 1.03)
    ax1.grid(True, axis="y")
    ax1.legend(frameon=False, loc="center left", fontsize=8)
    ax1.set_title("(a) per-process committee load", fontsize=9)

    # (b) aggregate view: byz slot share vs uniform baseline, byz-free fraction
    uniform = len(byz) / args.n
    ax2.axhline(uniform, color=NEUTRAL, ls=":", lw=1)
    ax2.annotate(f"uniform selection ({len(byz)}/{args.n})",
                 xy=(xs[0], uniform), xytext=(xs[0], uniform + 0.04),
                 fontsize=7.5, color=NEUTRAL)
    ax2.plot(xs, slot_share, color=BYZ, lw=2, ls="--", marker="s", ms=3,
             markevery=3, label="byz. share of committee slots")
    ax2.plot(xs, byz_free, color=HONEST, lw=2, marker="o", ms=3,
             markevery=3, label="byz-free broadcasts")
    ax2.set_xlabel("epoch")
    ax2.set_ylabel("fraction")
    ax2.set_ylim(-0.03, 1.03)
    ax2.grid(True, axis="y")
    ax2.legend(frameon=False, loc="center left", fontsize=8)
    ax2.set_title("(b) byzantine committee footprint", fontsize=9)

    if args.attack_epoch is not None:
        for ax in (ax1, ax2):
            ax.axvline(args.attack_epoch, color=NEUTRAL, ls="--", lw=1)
        ax1.annotate("attack starts", xy=(args.attack_epoch, 0.05),
                     xytext=(args.attack_epoch + 0.6, 0.05),
                     fontsize=7.5, color=NEUTRAL)

    for ax in (ax1, ax2):
        ax.spines["top"].set_visible(False)
        ax.spines["right"].set_visible(False)

    fig.tight_layout()
    out = args.out or os.path.join(args.run_dir, "committee_load")
    fig.savefig(out + ".pdf", bbox_inches="tight")
    print(f"wrote {out}.pdf")

    # console summary
    print("epoch  byz_mean_incl  honest_mean_incl  byz_slot_share  byz_free")
    for i, ep in enumerate(xs):
        print(f"{ep:5d}  {b_mean[i]:13.3f}  {h_mean[i]:16.3f}"
              f"  {slot_share[i]:14.3f}  {byz_free[i]:8.3f}")


if __name__ == "__main__":
    main()
