"""
Ridge regression + UCB committee optimizer for OptiBRB.

Uses per-message delivery latencies to estimate each process's latency
impact via Ridge regression, then selects committees using UCB exploration.

Input layout (written by test/learn/main.go):
  <learning_dir>/latency_<N>.csv   per-message latencies (process, broadcast_id, latency_ms)
  <learning_dir>/config_<N>.csv    node,in_committee pairs for epoch N.

CLI contract (drop-in compatible with the Go harness's parseAnomalyOutput):
  python learning_linear_regression.py <learning_dir> [window_size]

Stdout ends with a pandas table whose columns include at minimum
  node, anomaly_score, is_anomaly, suggested_committee
so that test/learn/main.go can parse it unchanged.
"""

from __future__ import annotations

import argparse
import csv
import io
import os
import sys
from collections import defaultdict

import numpy as np
import pandas as pd
from sklearn.linear_model import Ridge

# ============================================================
# PROTOCOL PARAMETERS — adjust to match your setup
# ============================================================
N = 7          # total number of processes
f = 1          # max Byzantine processes
Q = (N + f + 1 + 1) // 2  # ceil((N+f+1)/2) = 5

COMMITTEE_SIZES = {
    "S_send":   Q,           # 5
    "S_echo":   f + 1,       # 3
    "S_q_echo": 2 * f + 1,   # 5
}

# UCB exploration constant.
C_EXPLORE = 1.0

# Ridge regression regularization.
LAMBDA_REG = 1.0


# ============================================================
# INPUT LOADING
# ============================================================

def _epoch_files(learning_dir: str) -> list[tuple[int, str, str]]:
    """Return sorted (epoch_num, latency_csv, config_csv) triples."""
    out: list[tuple[int, str, str]] = []
    for name in os.listdir(learning_dir):
        if not name.startswith("latency_") or not name.endswith(".csv"):
            continue
        try:
            n = int(name[len("latency_"):-len(".csv")])
        except ValueError:
            continue
        latency_csv = os.path.join(learning_dir, name)
        config_csv = os.path.join(learning_dir, f"config_{n}.csv")
        if not os.path.exists(config_csv):
            raise FileNotFoundError(f"missing config sidecar for {latency_csv}")
        out.append((n, latency_csv, config_csv))
    out.sort(key=lambda t: t[0])
    return out


def _committee_from_config(config_csv: str) -> list[int]:
    """Read config CSV and return a binary committee vector [0/1, ...]."""
    cfg = pd.read_csv(config_csv)
    mask = cfg["in_committee"].astype(str).str.lower().isin(["true", "1"])
    return [1 if m else 0 for m in mask]


# ============================================================
# IMPLEMENTATION
# ============================================================

def parse_latencies(csv_path: str) -> dict[str, dict[int, float]]:
    """Parse latency CSV into {broadcast_id: {process_idx: latency}}."""
    broadcasts: dict[str, dict[int, float]] = defaultdict(dict)
    with open(csv_path) as fh:
        reader = csv.DictReader(fh)
        for row in reader:
            proc_idx = int(row["process"].split("-")[1])
            bid = row["broadcast_id"]
            latency = float(row["latency_ms"])
            broadcasts[bid][proc_idx] = latency
    return dict(broadcasts)


def robust_aggregate(latencies: dict[int, float], f: int) -> float:
    """
    Byzantine-robust aggregation: sort values, trim top-f and bottom-f,
    return median of remaining.
    """
    values = sorted(latencies.values())
    if len(values) <= 2 * f:
        return float(np.median(values))
    trimmed = values[f : len(values) - f]
    return float(np.median(trimmed))


def aggregate_epoch_latency(latency_csv: str, f: int) -> float:
    """
    For one epoch: robustly aggregate each broadcast's latency across
    process reports, then take median across broadcasts.
    Returns a single scalar latency for the epoch.
    """
    broadcasts = parse_latencies(latency_csv)
    per_broadcast = []
    for bid in sorted(broadcasts.keys()):
        agg = robust_aggregate(broadcasts[bid], f)
        per_broadcast.append(agg)
    return float(np.median(per_broadcast))


def fit_ridge(X: np.ndarray, y: np.ndarray, lambda_reg: float):
    """
    Fit ridge regression: y = X @ beta + noise.

    Returns:
        beta:  (N,) coefficient vector — per-process latency impact
        sigma: (N,) standard error vector — uncertainty on each beta
        s2:    residual variance estimate
    """
    n_samples, n_features = X.shape

    model = Ridge(alpha=lambda_reg, fit_intercept=False)
    model.fit(X, y)
    beta = model.coef_

    # Compute standard errors (sklearn doesn't provide these)
    XtX_inv = np.linalg.inv(X.T @ X + lambda_reg * np.eye(n_features))
    y_pred = model.predict(X)
    residuals = y - y_pred
    dof = max(n_samples - n_features, 1)
    s2 = np.sum(residuals ** 2) / dof
    if s2 < 1e-12:
        s2 = max(np.var(y), 1e-6)

    sigma = np.sqrt(np.diag(XtX_inv) * s2)

    return beta, sigma, s2


def compute_ucb_scores(
    beta: np.ndarray,
    sigma: np.ndarray,
    n_epochs: int,
    times_in_committee: np.ndarray,
    c_explore: float,
) -> np.ndarray:
    """
    Compute optimistic (lower-is-better) score per process.

    score_i = beta_i - c * sigma_i * sqrt(ln(T+1) / (n_i + 1))

    Low score = either genuinely low latency impact (exploit)
                or high uncertainty (explore).
    """
    count_factor = np.sqrt(np.log(n_epochs + 1) / (times_in_committee + 1))
    scores = beta - c_explore * sigma * count_factor
    return scores


def select_committees(
    scores: np.ndarray,
    committee_sizes: dict[str, int],
    n_processes: int,
) -> dict:
    """
    Given per-process UCB scores (lower = better), assign committees.

    Returns:
        committees: {name: sorted list of process indices}
        committee_vector: [0/1] per process (in any committee or not)
    """
    ranking = np.argsort(scores).tolist()

    committees = {}
    for name, size in committee_sizes.items():
        committees[name] = sorted(ranking[:size])

    in_any = set()
    for members in committees.values():
        in_any.update(members)
    committee_vector = [1 if i in in_any else 0 for i in range(n_processes)]

    return {
        "committees": committees,
        "committee_vector": committee_vector,
        "ranking": ranking,
    }


# ============================================================
# PIPELINE
# ============================================================

def run_pipeline(
    learning_dir: str,
    window_size: int = 10,
) -> pd.DataFrame:
    """
    Replay the full pipeline over every available epoch in `learning_dir`
    and return the final per-node report in the format expected by main.go.
    """
    files = _epoch_files(learning_dir)
    if not files:
        raise ValueError(f"no latency_*.csv files found in {learning_dir}")

    n_epochs = len(files)

    # Build X (committee vectors) and y (aggregated latencies).
    X_rows = []
    y_values = []
    for epoch_num, latency_csv, config_csv in files:
        committee = _committee_from_config(config_csv)
        X_rows.append(committee)
        lat = aggregate_epoch_latency(latency_csv, f)
        y_values.append(lat)

    X = np.array(X_rows, dtype=float)
    y = np.array(y_values)

    # Fit ridge regression.
    beta, sigma, s2 = fit_ridge(X, y, LAMBDA_REG)
    times_in_committee = np.sum(X, axis=0)

    # Compute UCB scores (lower = better).
    scores = compute_ucb_scores(beta, sigma, n_epochs, times_in_committee, C_EXPLORE)

    # Select committees.
    result = select_committees(scores, COMMITTEE_SIZES, N)
    selected_set = set()
    for members in result["committees"].values():
        selected_set.update(members)

    # Determine suspicious nodes.
    suspicious = set()
    if n_epochs >= 3:
        suspicious = {
            i for i in range(N)
            if beta[i] > 0 and sigma[i] < abs(beta[i])
        }

    # Convert UCB scores to anomaly_score (higher = more trusted).
    # Invert and min-max normalize to [0, 1].
    inverted = -scores
    s_min, s_max = float(np.min(inverted)), float(np.max(inverted))
    if s_max - s_min < 1e-12:
        anomaly_scores = np.full(N, 0.5)
    else:
        anomaly_scores = (inverted - s_min) / (s_max - s_min)

    # Build report DataFrame.
    report = pd.DataFrame({
        "node": [f"node-{i}" for i in range(N)],
        "anomaly_score": anomaly_scores,
        "is_anomaly": [i in suspicious for i in range(N)],
        "suggested_committee": [i in selected_set for i in range(N)],
    })

    # Sort by anomaly_score descending (most trusted first), node id asc as tiebreaker.
    report = report.sort_values(
        ["anomaly_score", "node"], ascending=[False, True]
    ).reset_index(drop=True)

    return report


# ============================================================
# CLI
# ============================================================

def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("learning_dir", help="directory with latency_*.csv and config_*.csv")
    parser.add_argument("window_size", nargs="?", type=int, default=10)
    args = parser.parse_args(argv)

    report = run_pipeline(args.learning_dir, window_size=args.window_size)

    print("\n=== Ridge Regression Committee Selection ===\n")
    print(report.to_string(index=False))
    print()

    selected = report[report["suggested_committee"]]["node"].tolist()
    print(f"Suggested committee: {selected}")
    anomalies = report[report["is_anomaly"]]["node"].tolist()
    if anomalies:
        print(f"Flagged as anomalous: {anomalies}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))