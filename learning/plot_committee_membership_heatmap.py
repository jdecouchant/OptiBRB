#!/usr/bin/env python3
"""Heatmap of how often each process was on the committee across epochs."""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd


def parse_args(argv: list[str]) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description=(
            "Plot committee membership frequency from learning experiment "
            "data/config_*.csv (optional --timeline for per-epoch panel)."
        )
    )
    p.add_argument(
        "--dir",
        required=True,
        help="Experiment directory (contains data/config_*.csv; optional config.json).",
    )
    p.add_argument(
        "--output",
        default=None,
        help="Output PNG path (default: <dir>/committee_membership_heatmap.png).",
    )
    p.add_argument(
        "--timeline",
        action="store_true",
        help="Also plot epoch-by-epoch committee membership (second panel).",
    )
    return p.parse_args(argv)


def node_index(node_name: str) -> int:
    m = re.search(r"(\d+)\s*$", str(node_name).strip())
    if not m:
        raise ValueError(f"cannot parse node id from {node_name!r}")
    return int(m.group(1))


def load_byzantine_ids(experiment_dir: Path) -> set[int]:
    config_path = experiment_dir / "config.json"
    if not config_path.is_file():
        return set()
    with config_path.open() as f:
        cfg = json.load(f)
    byz = cfg.get("byzantine_nodes") or {}
    return {int(k) for k in byz}


def load_committee_matrix(data_dir: Path) -> tuple[np.ndarray, list[str], list[int]]:
    config_files = sorted(
        data_dir.glob("config_*.csv"),
        key=lambda p: int(p.stem.split("_", 1)[1]),
    )
    if not config_files:
        raise FileNotFoundError(f"no config_*.csv files in {data_dir}")

    epochs: list[int] = []
    rows: list[list[int]] = []
    node_labels: list[str] | None = None

    for path in config_files:
        epoch = int(path.stem.split("_", 1)[1])
        df = pd.read_csv(path)
        if "node" not in df.columns or "in_committee" not in df.columns:
            raise ValueError(f"{path} must have columns node,in_committee")

        df = df.copy()
        df["_idx"] = df["node"].map(node_index)
        df = df.sort_values("_idx")
        nodes = df["node"].astype(str).tolist()
        in_committee = (
            df["in_committee"].astype(str).str.lower().isin(["true", "1"]).astype(int)
        )

        if node_labels is None:
            node_labels = nodes
        elif nodes != node_labels:
            raise ValueError(f"node order mismatch in {path}")

        epochs.append(epoch)
        rows.append(in_committee.tolist())

    assert node_labels is not None
    return np.array(rows, dtype=int), node_labels, epochs


def short_label(node: str) -> str:
    return f"p{node_index(node)}"


def plot_heatmap(
    membership: np.ndarray,
    node_labels: list[str],
    epochs: list[int],
    byzantine_ids: set[int],
    output_path: Path,
    *,
    show_timeline: bool,
) -> None:
    n_epochs, n_nodes = membership.shape
    counts = membership.sum(axis=0)
    rates = counts / n_epochs if n_epochs else np.zeros(n_nodes)

    x_labels = [short_label(n) for n in node_labels]
    byz_mask = [node_index(n) in byzantine_ids for n in node_labels]

    if show_timeline:
        fig, axes = plt.subplots(
            2,
            1,
            figsize=(max(10, n_nodes * 0.55), 6.5),
            height_ratios=[1, 2.8],
            gridspec_kw={"hspace": 0.35},
        )
        ax_rate, ax_time = axes
    else:
        fig, ax_rate = plt.subplots(figsize=(max(10, n_nodes * 0.55), 2.2))
        ax_time = None

    # Aggregate: how often each process was on any committee.
    rate_img = rates.reshape(1, -1)
    im0 = ax_rate.imshow(rate_img, aspect="auto", vmin=0, vmax=1, cmap="YlOrRd")
    ax_rate.set_yticks([0])
    ax_rate.set_yticklabels([""])
    ax_rate.set_xticks(range(n_nodes))
    ax_rate.set_xticklabels(x_labels)
    for j, (cnt, rate) in enumerate(zip(counts, rates)):
        ax_rate.text(
            j,
            0,
            f"{int(cnt)}/{n_epochs}\n{rate:.0%}",
            ha="center",
            va="center",
            fontsize=8,
            color="black" if rate < 0.65 else "white",
        )
    # q_size = int(membership.sum(axis=1)[0]) if n_epochs else 0
    # ax_rate.set_title(
    #     f"Committee membership frequency ({n_epochs} epochs, |committee|={q_size})"
    # )
    cbar0 = fig.colorbar(im0, ax=ax_rate, fraction=0.025, pad=0.02)
    # cbar0.set_label("fraction of epochs in committee")

    for j, is_byz in enumerate(byz_mask):
        if is_byz:
            ax_rate.axvline(j - 0.5, color="#2166ac", linewidth=2, alpha=0.35)
            ax_rate.axvline(j + 0.5, color="#2166ac", linewidth=2, alpha=0.35)

    if ax_time is not None:
        im1 = ax_time.imshow(
            membership.T,
            aspect="auto",
            vmin=0,
            vmax=1,
            cmap="Greys",
            interpolation="nearest",
        )
        ax_time.set_xlabel("epoch")
        ax_time.set_ylabel("process")
        ax_time.set_xticks(range(n_epochs))
        ax_time.set_xticklabels(epochs, rotation=45, ha="right", fontsize=7)
        ax_time.set_yticks(range(x))
        ax_time.set_yticklabels(x_labels)
        ax_time.set_title("Committee membership per epoch (1 = in committee)")
        cbar1 = fig.colorbar(im1, ax=ax_time, fraction=0.02, pad=0.02)
        cbar1.set_ticks([0, 1])
        cbar1.set_ticklabels(["out", "in"])

        for j, is_byz in enumerate(byz_mask):
            if is_byz:
                ax_time.axhline(j - 0.5, color="#2166ac", linewidth=1.5, alpha=0.5)
                ax_time.axhline(j + 0.5, color="#2166ac", linewidth=1.5, alpha=0.5)

    # if byzantine_ids:
    #     fig.text(
    #         0.99,
    #         0.01,
    #         f"Byzantine (config.json): {sorted(byzantine_ids)}",
    #         ha="right",
    #         va="bottom",
    #         fontsize=8,
    #         color="#2166ac",
    #     )

    fig.subplots_adjust(top=0.92, bottom=0.08)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(output_path, dpi=150, bbox_inches="tight")
    plt.close(fig)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv or sys.argv[1:])
    experiment_dir = Path(args.dir).resolve()
    data_dir = experiment_dir / "data"
    if not data_dir.is_dir():
        raise SystemExit(f"error: data directory not found: {data_dir}")

    membership, node_labels, epochs = load_committee_matrix(data_dir)
    byzantine_ids = load_byzantine_ids(experiment_dir)
    output = (
        Path(args.output)
        if args.output
        else experiment_dir / "committee_membership_heatmap.png"
    )

    plot_heatmap(
        membership,
        node_labels,
        epochs,
        byzantine_ids,
        output,
        show_timeline=args.timeline,
    )
    print(f"Wrote {output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
