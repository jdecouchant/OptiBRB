"""Plot mean BRB latency per epoch, one line per method.

Reads a CSV with at least these columns:
    epoch, mean_ms
and optionally:
    method   (defaults to "adaptive" if the column is missing)

Each row is one fixed-committee run; `mean_ms` is the per-run aggregate
written by the test harness (see writeLatencySummary in test/logs.go).

Usage:
    python plot_summary.py path/to/summary.csv [--out path/to/plot.png]
"""

import argparse
import sys
from pathlib import Path

import matplotlib.pyplot as plt
import pandas as pd

BOOTSTRAPPING_THRESHOLD = 10  # mirrors learning_boosted.py

STYLE = {
    "adaptive": {"linestyle": "-",  "marker": "o", "color": "tab:blue"},
    "oracle":   {"linestyle": "--", "marker": "",  "color": "tab:green"},
    "naive":    {"linestyle": "--", "marker": "",  "color": "tab:red"},
    "random":   {"linestyle": ":",  "marker": "",  "color": "tab:orange"},
}


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("csv", type=Path, help="path to summary.csv")
    ap.add_argument("--out", type=Path, default=None,
                    help="output PNG path (default: <csv>.png)")
    args = ap.parse_args(argv)

    df = pd.read_csv(args.csv)
    for required in ("epoch", "mean_ms"):
        if required not in df.columns:
            sys.exit(f"CSV is missing required column: {required!r}")
    if "method" not in df.columns:
        df["method"] = "adaptive"

    fig, ax = plt.subplots(figsize=(9, 5))
    for method, sub in df.groupby("method"):
        sub = sub.sort_values("epoch")
        style = STYLE.get(method, {"linestyle": "-", "marker": "o"})
        ax.plot(sub["epoch"], sub["mean_ms"], label=method, **style)
        if "std_ms" in sub.columns:
            ax.fill_between(
                sub["epoch"],
                sub["mean_ms"] - sub["std_ms"],
                sub["mean_ms"] + sub["std_ms"],
                alpha=0.15,
                color=style.get("color", None),
            )

    # Mark the boundary between bootstrap (random committees) and learning.
    if (df["method"] == "adaptive").any():
        ax.axvline(BOOTSTRAPPING_THRESHOLD - 0.5, color="grey",
                   linestyle=":", alpha=0.6)
        ymin, ymax = ax.get_ylim()
        ax.text(BOOTSTRAPPING_THRESHOLD - 0.5, ymax,
                " bootstrap │ learning",
                va="top", ha="left", color="grey", fontsize=9)

    all_epochs = sorted(df["epoch"].unique())
    ax.set_xticks(all_epochs)
    ax.set_xlabel("Epoch  (one fixed-committee run)")
    ax.set_ylabel("Mean BRB latency (ms)")
    ax.set_title("BRB latency per epoch")
    ax.legend(title="Method")
    ax.grid(True, alpha=0.3)

    out = args.out or args.csv.with_suffix(".png")
    fig.tight_layout()
    fig.savefig(out, dpi=150)
    print(f"Wrote {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
