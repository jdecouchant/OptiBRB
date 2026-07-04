#!/usr/bin/env python3
"""Per-process message load: OptiBRB vs Bracha.

Parses the cumulative [MSG_LOAD] lines that each replica prints at epoch
boundaries and produces a single-column grouped bar chart of messages
received over the network per BRB-delivered payload, one bar pair per
process, plus a console table with the per-type breakdown and the spread
across processes.

Line format (see Handler::print_msg_load):
  [MSG_LOAD] <id> epoch <e> send=.. echo=.. q_echo=.. ready=.. recover=.. total=..

Usage:
  python3 message_load_plot.py --optibrb das5_runs/<job> --bracha das5_runs/<job> \
      [--epochs 1:19] [--payloads-per-epoch 65] [--out message_load]

Counts are cumulative, so the slice [a:b] uses counts(b) - counts(a-1).
Epoch 0 is skipped by default (steady-state metric; connection setup and
committee bootstrap distort the first epoch).
"""
import argparse
import glob
import os
import re

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

TYPES = ["send", "echo", "q_echo", "ready", "recover"]

OPTIBRB_COLOR = "#2a78d6"
BRACHA_COLOR = "#1baf7a"
NEUTRAL = "#52514e"
GRID = "#e6e5e1"

LINE_RE = re.compile(
    r"\[MSG_LOAD\] \S+ epoch (\d+) send=(\d+) echo=(\d+) q_echo=(\d+) "
    r"ready=(\d+) recover=(\d+) total=(\d+)")


def load_run(run_dir):
    """Return {process_idx: {epoch: {type: cumulative_count}}}."""
    per_proc = {}
    paths = glob.glob(os.path.join(run_dir, "logs", "node-*.log"))
    if not paths:
        raise SystemExit(f"no logs/node-*.log under {run_dir}")
    for path in paths:
        m = re.search(r"node-(\d+)\.log$", path)
        if not m:
            continue
        proc = int(m.group(1))
        epochs = {}
        with open(path) as fh:
            for line in fh:
                lm = LINE_RE.search(line)
                if not lm:
                    continue
                ep = int(lm.group(1))
                epochs[ep] = {t: int(lm.group(2 + i)) for i, t in enumerate(TYPES)}
        if epochs:
            per_proc[proc] = epochs
    if not per_proc:
        raise SystemExit(f"no [MSG_LOAD] lines found under {run_dir}/logs "
                         "(binary built before the counters were added?)")
    return per_proc


def slice_counts(per_proc, first, last):
    """Per-process received counts within epochs [first, last], per type."""
    out = {}
    for proc, epochs in per_proc.items():
        if last not in epochs:
            raise SystemExit(f"node-{proc}: epoch {last} missing "
                             f"(has up to {max(epochs)}); pass --epochs")
        hi = epochs[last]
        lo = epochs.get(first - 1, {t: 0 for t in TYPES})
        out[proc] = {t: hi[t] - lo[t] for t in TYPES}
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--optibrb", required=True, help="OptiBRB run dir")
    ap.add_argument("--bracha", required=True, help="Bracha run dir")
    ap.add_argument("--epochs", default=None, metavar="A:B",
                    help="inclusive epoch slice (default: 1 to last epoch "
                         "common to both runs; epoch 0 skipped as warm-up)")
    ap.add_argument("--payloads-per-epoch", type=int, default=65,
                    help="trigger threshold used in the runs (default: 65)")
    ap.add_argument("--out", default="message_load")
    args = ap.parse_args()

    runs = {"OptiBRB": load_run(args.optibrb), "Bracha": load_run(args.bracha)}

    common_last = min(max(epochs) for run in runs.values()
                      for epochs in run.values())
    if args.epochs:
        first, last = (int(x) for x in args.epochs.split(":"))
    else:
        first, last = 1, common_last
    n_payloads = (last - first + 1) * args.payloads_per_epoch
    print(f"epochs {first}..{last} -> {n_payloads} delivered payloads")

    sliced = {name: slice_counts(run, first, last) for name, run in runs.items()}
    procs = sorted(set(sliced["OptiBRB"]) | set(sliced["Bracha"]))

    # Console table: per-payload received counts, per type and total.
    for name in runs:
        print(f"\n[{name}] messages received per delivered payload")
        print("  proc   " + "".join(f"{t:>9}" for t in TYPES) + f"{'total':>9}")
        totals = []
        for p in procs:
            c = sliced[name].get(p)
            if c is None:
                continue
            per_payload = [c[t] / n_payloads for t in TYPES]
            tot = sum(per_payload)
            totals.append(tot)
            print(f"  {p:4d}   " + "".join(f"{v:9.2f}" for v in per_payload)
                  + f"{tot:9.2f}")
        mean = sum(totals) / len(totals)
        print(f"  spread: min={min(totals):.2f} mean={mean:.2f} "
              f"max={max(totals):.2f} (max/min={max(totals)/min(totals):.2f})")

    o = [sum(sliced["OptiBRB"][p].values()) / n_payloads for p in procs]
    b = [sum(sliced["Bracha"][p].values()) / n_payloads for p in procs]
    print(f"\nnetwork-wide total per payload: OptiBRB={sum(o):.1f} "
          f"Bracha={sum(b):.1f} (reduction {sum(b)/sum(o):.2f}x)")

    plt.rcParams.update({
        "font.size": 8, "axes.edgecolor": NEUTRAL, "axes.linewidth": 0.8,
        "axes.labelcolor": "#0b0b0b", "xtick.color": NEUTRAL,
        "ytick.color": NEUTRAL, "grid.color": GRID, "grid.linewidth": 0.6,
        "legend.fontsize": 7.5,
    })
    fig, ax = plt.subplots(figsize=(3.4, 2.3), dpi=200)
    w = 0.38
    xs = range(len(procs))
    ax.bar([x - w / 2 for x in xs], b, width=w, color=BRACHA_COLOR,
           label="Bracha", zorder=2)
    ax.bar([x + w / 2 for x in xs], o, width=w, color=OPTIBRB_COLOR,
           label="OptiBRB", zorder=2)
    ax.set_xticks(list(xs))
    ax.set_xticklabels([f"$p_{{{p}}}$" for p in procs], fontsize=7)
    ax.set_ylabel("messages received / payload")
    ax.set_xlabel("process")
    ax.grid(True, axis="y", zorder=0)
    ax.legend(frameon=False, ncol=2, loc="upper center")
    ax.set_ylim(0, max(b) * 1.25)
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)

    fig.tight_layout()
    fig.savefig(args.out + ".pdf", bbox_inches="tight")
    print(f"wrote {args.out}.pdf")


if __name__ == "__main__":
    main()
