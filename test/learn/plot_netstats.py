#!/usr/bin/env python3
"""
Plot total bytes OUT at target throughput (epoch=2) for Bracha vs OptiBRB,
across f in {1, 3, 5}.

Expects data at:
  experiments/throughput_bracha_f_{f}_static_silent/data/netstats.csv
  experiments/throughput_optibrb_f_{f}_static_silent/data/netstats.csv
"""

import os
from typing import Optional

import numpy as np
import pandas as pd
import matplotlib.pyplot as plt

EXPERIMENTS_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "experiments")
TARGET_EPOCH = 1
F_VALUES = [1, 3, 5]
COLORS = {"bracha": "#4C72B0", "optibrb": "#DD8452"}


def load_bytes_out(f_value: int, protocol: str) -> Optional[float]:
    path = os.path.join(
        EXPERIMENTS_DIR,
        f"throughput_{protocol}_f_{f_value}_static_silent",
        "data",
        "netstats.csv",
    )
    if not os.path.exists(path):
        return None
    df = pd.read_csv(path)
    epoch_df = df[df["epoch"] == TARGET_EPOCH]
    # Byzantine nodes are IDs 1..f; exclude them and the TOTAL row
    byzantine_containers = {f"t0-node-{i}-1" for i in range(1, f_value + 1)}
    honest_df = epoch_df[
        (epoch_df["container"] != "TOTAL") &
        (~epoch_df["container"].isin(byzantine_containers))
    ]
    if honest_df.empty:
        return None
    return float(honest_df["bytes_out"].sum())


x = np.arange(len(F_VALUES))
width = 0.35

bracha_vals = [load_bytes_out(f, "bracha") for f in F_VALUES]
optibrb_vals = [load_bytes_out(f, "optibrb") for f in F_VALUES]

fig, ax = plt.subplots(figsize=(7, 5))

for i, (f, b, o) in enumerate(zip(F_VALUES, bracha_vals, optibrb_vals)):
    ratio = (o / b) if (b is not None and o is not None) else None

    ax.bar(x[i] - width / 2, 1.0, width, label="Bracha" if i == 0 else "", color=COLORS["bracha"], alpha=0.85)

    if ratio is not None:
        bar = ax.bar(x[i] + width / 2, ratio, width, label="OptiBRB" if i == 0 else "", color=COLORS["optibrb"], alpha=0.85)
        ax.text(x[i] + width / 2, ratio + 0.01, f"{ratio:.2f}x", ha="center", va="bottom", fontsize=9)
    else:
        ax.bar(x[i] + width / 2, 0, width, label="OptiBRB" if i == 0 else "", color=COLORS["optibrb"], alpha=0.85)
        ax.text(x[i] + width / 2, 0.02, "N/A", ha="center", va="bottom", fontsize=8, color="gray")

ax.axhline(1.0, color="gray", linestyle="--", linewidth=0.8)
ax.set_xlabel("f (number of Byzantine nodes tolerated)", fontsize=11)
ax.set_ylabel("Relative Bytes OUT (Bracha = 1.0)", fontsize=11)
ax.set_title("Network Output at Target Throughput (epoch=1): Bracha vs OptiBRB", fontsize=12, fontweight="bold")
ax.set_xticks(x)
ax.set_xticklabels([f"f={f}" for f in F_VALUES])
ax.legend(fontsize=10)
ax.set_ylim(0)

plt.tight_layout()
out_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "network_comparison.png")
plt.savefig(out_path, dpi=150, bbox_inches="tight")
print(f"Saved to {out_path}")
plt.show()
