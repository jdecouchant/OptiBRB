import argparse
import os
import sys

import pandas as pd
import matplotlib.pyplot as plt
import numpy as np


def parse_args(argv: list[str]) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description='Plot per-epoch trust scores from <dir>/trust_scores.csv'
    )
    p.add_argument(
        "--dir",
        required=True,
        help='Base directory containing "trust_scores.csv" (and optionally "latency_{i}.csv").',
    )
    p.add_argument(
        "--ids",
        required=True,
        nargs="+",
        type=int,
        help="Process ids to plot (integers). Hard limit: 6 ids.",
    )
    p.add_argument(
        "--switch_epoch",
        type=int,
        default=None,
        help="Epoch at which Byzantine behavior changed; draws a dotted red vertical line.",
    )
    p.add_argument(
        "--f",
        type=int,
        default=None,
        help="Fault tolerance f: trimmed-median latency overlay; processes 1..1+f use dotted lines.",
    )
    return p.parse_args(argv)


def trimmed_median_latency_for_epoch(latency_csv: str, f: int) -> float | None:
    """
    latency_{i}.csv columns: process,broadcast_id,latency_ms

    For each process:
      - median(latency_ms)
    Then:
      - sort per-process medians
      - trim bottom/top f
      - take median of remaining
    """
    df = pd.read_csv(latency_csv)
    required = {"process", "latency_ms"}
    if not required.issubset(df.columns):
        raise SystemExit(f"error: {latency_csv} must contain columns {sorted(required)}")

    proc_ids = (
        df["process"]
        .astype(str)
        .str.extract(r"(\d+)\s*$", expand=False)
        .astype(float)
    )
    df = df.assign(_proc_id=proc_ids)
    df = df.dropna(subset=["_proc_id", "latency_ms"])
    if df.empty:
        return None

    per_proc_medians = (
        df.groupby("_proc_id")["latency_ms"]
        .median()
        .astype(float)
        .tolist()
    )
    if len(per_proc_medians) < 2 * f + 1:
        return None

    med_sorted = sorted(per_proc_medians)
    trimmed = med_sorted[f : len(med_sorted) - f]
    if not trimmed:
        return None
    return float(np.median(trimmed))


# Distinct colors (tab20); one color per plotted series.
_SERIES_COLORS = plt.cm.tab20.colors


def color_for_series(index: int) -> str:
    return _SERIES_COLORS[index % len(_SERIES_COLORS)]


def linestyle_for_process(pid: int, f: int | None) -> str:
    """Processes 1..1+f (inclusive) are dotted; all others solid."""
    if f is not None and 1 <= pid < 1 + f:
        return "--"
    return "-"


def main(argv: list[str]) -> int:
    args = parse_args(argv)

    # Plot styling tuned for thesis figures.
    plt.rcParams.update(
        {
            "font.size": 14,
            "axes.titlesize": 16,
            "axes.labelsize": 16,
            "xtick.labelsize": 13,
            "ytick.labelsize": 13,
            "legend.fontsize": 13,
        }
    )
    line_width = 2.5

    # Wider + taller figure for thesis-ready PNG exports.
    plt.figure(figsize=(14, 7.5))

    if args.f is not None and args.f < 0:
        raise SystemExit("error: --f must be >= 0")

    base_dir = os.path.expanduser(args.dir)
    csv_path = os.path.join(base_dir, "trust_scores.csv")
    out_path = os.path.join(base_dir, "trust_over_epochs_plot.png")

    if not os.path.exists(csv_path):
        raise SystemExit(f"error: missing CSV file: {csv_path}")

    df = pd.read_csv(csv_path)
    if "epoch" not in df.columns:
        raise SystemExit("error: CSV must contain an 'epoch' column")

    epochs = df["epoch"].astype(int).tolist()
    max_epoch = int(max(epochs)) if epochs else 0

    for i, pid in enumerate(args.ids):
        col = f"node_{pid}"
        if col not in df.columns:
            raise SystemExit(f"error: CSV missing column '{col}' (for process id {pid})")
        plt.plot(
            epochs,
            df[col].tolist(),
            label=f"Reputation of process {pid}",
            linewidth=line_width,
            color=color_for_series(i),
            linestyle=linestyle_for_process(pid, args.f),
        )

    plt.ylim(0.0, 1.0)
    plt.yticks(np.arange(0.0, 1.0 + 1e-9, 0.1))
    plt.xlim(0, max_epoch)
    plt.xticks(np.arange(0, max_epoch + 1, 1))

    plt.xlabel("Epoch Count")
    plt.ylabel("Reputation Value (R)")
    plt.grid(True, axis="both", alpha=0.3, linewidth=0.8)
    ax = plt.gca()
    ax.spines["left"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.spines["top"].set_visible(False)

    # Optional: overlay trimmed-median latency series on a second y-axis.
    if args.f is not None:
        latencies = []
        for e in epochs:
            latency_csv = os.path.join(base_dir, f"latency_{int(e)}.csv")
            if not os.path.exists(latency_csv):
                latency_csv = os.path.join(base_dir, "data", f"latency_{int(e)}.csv")
            if not os.path.exists(latency_csv):
                latencies.append(np.nan)
                continue

            lat = trimmed_median_latency_for_epoch(latency_csv, int(args.f))
            latencies.append(np.nan if lat is None else float(lat))

        ax2 = ax.twinx()
        ax2.spines["top"].set_visible(False)
        ax2.spines["left"].set_visible(False)
        ax2.plot(
            epochs,
            latencies,
            color="black",
            linestyle="-",
            linewidth=2.2,
            alpha=0.9,
            label="Trimmed-median latency",
        )
        ax2.set_ylabel("Latency (ms)")

    if args.switch_epoch is not None:
        ax.axvline(
            x=int(args.switch_epoch),
            color="red",
            linestyle=":",
            linewidth=2.0,
            alpha=0.9,
            label=f"Byzantine switch @ epoch {int(args.switch_epoch)}",
        )

    # Merge legends from both axes if latency overlay is enabled.
    handles, labels = ax.get_legend_handles_labels()
    if args.f is not None:
        h2, l2 = ax2.get_legend_handles_labels()
        handles += h2
        labels += l2
    ax.legend(handles, labels, loc="best")

    plt.tight_layout()
    plt.savefig(out_path, dpi=300)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

