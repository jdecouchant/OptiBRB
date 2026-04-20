"""Plot BRB latency vs achieved throughput for one or more protocols.

Each positional argument is a CSV with at least these columns:
    achieved_throughput, mean_ms
and optionally:
    std_ms, label

Each row is one sweep point (fixed committee, varying achieved throughput).

When a single CSV is supplied and it contains a 'label' column, the rows are
grouped by that column (original behaviour).  When multiple CSVs are supplied,
each file is treated as one series; labels default to the file stem and can be
overridden with --labels.

Usage:
    python plot_latency_throughput.py path/to/summary.csv [--out path/to/plot.png]
    python plot_latency_throughput.py a.csv b.csv [--labels "Bracha" "OptiBRB"] [--out comparison.png]
"""

import argparse
import sys
from pathlib import Path

import matplotlib.pyplot as plt
import pandas as pd


def _series_from_csvs(paths: list[Path], labels: list[str]) -> list[tuple[str, pd.DataFrame]]:
    """Return (label, dataframe) pairs — one per CSV file."""
    series = []
    for path, label in zip(paths, labels):
        df = pd.read_csv(path)
        for required in ("achieved_throughput", "mean_ms"):
            if required not in df.columns:
                sys.exit(f"{path}: missing required column {required!r}")
        series.append((label, df))
    return series


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("csvs", nargs="+", type=Path, help="one or more summary CSV files")
    ap.add_argument("--labels", nargs="*", default=None,
                    help="display label for each CSV (defaults to file stem)")
    ap.add_argument("--out", type=Path, default=None,
                    help="output PNG path (default: beside first CSV)")
    args = ap.parse_args(argv)

    if args.labels is not None and len(args.labels) != len(args.csvs):
        sys.exit(f"--labels count ({len(args.labels)}) must match number of CSVs ({len(args.csvs)})")

    multi = len(args.csvs) > 1

    if multi or args.labels:
        labels = args.labels or [p.stem for p in args.csvs]
        all_series: list[tuple[str, pd.DataFrame]] = _series_from_csvs(args.csvs, labels)
        # flatten into (label, sub) pairs for the plot loop
        plot_pairs = [(label, df.sort_values("achieved_throughput")) for label, df in all_series]
    else:
        # single CSV — preserve original groupby-label behaviour
        df = pd.read_csv(args.csvs[0])
        for required in ("achieved_throughput", "mean_ms"):
            if required not in df.columns:
                sys.exit(f"CSV is missing required column: {required!r}")
        if "label" not in df.columns:
            df["label"] = args.csvs[0].stem
        plot_pairs = [
            (label, sub.sort_values("achieved_throughput"))
            for label, sub in df.groupby("label")
        ]

    fig, ax = plt.subplots(figsize=(9, 5))
    for label, sub in plot_pairs:
        line, = ax.plot(sub["achieved_throughput"], sub["mean_ms"],
                        marker="o", label=label)
        if "std_ms" in sub.columns:
            ax.fill_between(
                sub["achieved_throughput"],
                sub["mean_ms"] - sub["std_ms"],
                sub["mean_ms"] + sub["std_ms"],
                alpha=0.15,
                color=line.get_color(),
            )

    ax.set_xlabel("Achieved throughput (avg number of messages delivered per second)")
    ax.set_ylabel("Mean BRB latency (ms)")
    ax.set_title("BRB latency–throughput curve")
    ax.legend()
    ax.grid(True, alpha=0.3)

    first = args.csvs[0]
    if args.out:
        out = args.out
    elif multi:
        out = first.parent / "latency_throughput.png"
    else:
        out = first.with_stem(first.stem + "_latency_throughput").with_suffix(".png")
    fig.tight_layout()
    fig.savefig(out, dpi=150)
    print(f"Wrote {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
