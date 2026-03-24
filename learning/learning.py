#!/usr/bin/env python3
"""
UCB-based Committee Optimizer for Byzantine Reliable Broadcast.

Workflow:
  1. Run BRB epoch with current configuration
  2. Paste recorded latencies and committee vector into EPOCHS below
  3. Run this script → get new committee assignments
  4. Use new committees in next epoch
  5. Repeat

The model fits ridge regression to estimate per-process latency impact,
then uses UCB (Upper Confidence Bound) to balance exploration/exploitation
when selecting committees.
"""

import numpy as np
import csv
import io
from collections import defaultdict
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
# Higher = more exploration. Start with 1.0, decrease if you want
# faster convergence once you trust the estimates.
C_EXPLORE = 1.0

# Ridge regression regularization. Higher = more conservative estimates.
LAMBDA_REG = 1.0

# ============================================================
# EPOCH DATA — UPDATE THIS EVERY RUN
# Add a new dict to the list after each epoch.
# ============================================================
EPOCHS = [
    {
        # 1 = process was in ANY committee, 0 = not in any committee
        "committee": [1, 0, 1, 1, 1, 1, 0],
        "latencies_csv": """\
process,broadcast_id,latency_ms
node-0,node-2:0,1.46
node-0,node-3:0,1.68
node-0,node-4:0,2.06
node-0,node-5:0,2.09
node-0,node-6:0,1.74
node-1,node-2:0,1.05
node-1,node-3:0,1.36
node-1,node-4:0,1.93
node-1,node-5:0,1.94
node-1,node-6:0,1.38
node-2,node-2:0,1.58
node-2,node-3:0,1.42
node-2,node-4:0,2.18
node-2,node-5:0,2.22
node-2,node-6:0,1.55
node-3,node-2:0,1.20
node-3,node-3:0,1.81
node-3,node-4:0,1.56
node-3,node-5:0,1.59
node-3,node-6:0,1.34
node-4,node-2:0,1.29
node-4,node-3:0,1.44
node-4,node-4:0,4.37
node-4,node-5:0,2.16
node-4,node-6:0,1.29
node-5,node-2:0,1.43
node-5,node-3:0,1.43
node-5,node-4:0,2.61
node-5,node-5:0,5.88
node-5,node-6:0,1.24
node-6,node-2:0,1.30
node-6,node-3:0,1.38
node-6,node-4:0,2.96
node-6,node-5:0,2.98
node-6,node-6:0,2.75""",
    },
    {
        "committee": [1, 1, 1, 1, 0, 0, 1],
        "latencies_csv": """\
process,broadcast_id,latency_ms
node-0,node-0:0,10009.38
node-0,node-1:0,10005.89
node-0,node-3:0,10011.61
node-0,node-4:0,10009.64
node-0,node-6:0,10009.68
node-1,node-0:0,10006.94
node-1,node-1:0,10008.20
node-1,node-3:0,10011.46
node-1,node-4:0,10007.89
node-1,node-6:0,10009.43
node-2,node-0:0,10007.19
node-2,node-1:0,10005.75
node-2,node-3:0,10011.39
node-2,node-4:0,10008.98
node-2,node-6:0,10009.96
node-3,node-0:0,10007.18
node-3,node-1:0,10006.34
node-3,node-3:0,10015.01
node-3,node-4:0,10008.81
node-3,node-6:0,10009.05
node-4,node-0:0,10008.62
node-4,node-1:0,10006.24
node-4,node-3:0,10011.41
node-4,node-4:0,10010.99
node-4,node-6:0,10009.35
node-5,node-0:0,10007.62
node-5,node-1:0,10006.65
node-5,node-3:0,10011.52
node-5,node-4:0,10009.56
node-5,node-6:0,10009.58
node-6,node-0:0,10008.57
node-6,node-1:0,10006.30
node-6,node-3:0,10011.46
node-6,node-4:0,10007.90
node-6,node-6:0,10011.20""",
    },
    {
        "committee": [1, 0, 1, 1, 1, 1, 0],
        "latencies_csv": """\
process,broadcast_id,latency_ms
node-0,node-0:0,3.12
node-0,node-1:0,1.46
node-0,node-2:0,2.04
node-0,node-4:0,2.18
node-0,node-5:0,2.20
node-1,node-0:0,1.25
node-1,node-1:0,1.54
node-1,node-2:0,1.60
node-1,node-4:0,2.97
node-1,node-5:0,2.98
node-2,node-0:0,1.61
node-2,node-1:0,1.27
node-2,node-2:0,2.31
node-2,node-4:0,1.55
node-2,node-5:0,1.66
node-3,node-0:0,1.36
node-3,node-1:0,1.38
node-3,node-2:0,1.80
node-3,node-4:0,1.48
node-3,node-5:0,1.90
node-4,node-0:0,1.13
node-4,node-1:0,1.32
node-4,node-2:0,2.49
node-4,node-4:0,4.14
node-4,node-5:0,1.72
node-5,node-0:0,1.30
node-5,node-1:0,1.30
node-5,node-2:0,2.06
node-5,node-4:0,3.11
node-5,node-5:0,14.96
node-6,node-0:0,1.41
node-6,node-1:0,1.31
node-6,node-2:0,2.40
node-6,node-4:0,2.29
node-6,node-5:0,2.28""",
    },
    {
        "committee": [1, 0, 1, 1, 1, 1, 0],
        "latencies_csv": """\
process,broadcast_id,latency_ms
node-0,node-0:0,8.59
node-0,node-1:0,6.42
node-0,node-4:0,9.16
node-0,node-5:0,9.19
node-0,node-6:0,1.01
node-1,node-0:0,6.94
node-1,node-1:0,6.99
node-1,node-4:0,9.04
node-1,node-5:0,9.05
node-1,node-6:0,1.11
node-2,node-0:0,7.00
node-2,node-1:0,6.52
node-2,node-4:0,8.37
node-2,node-5:0,8.38
node-2,node-6:0,1.41
node-3,node-0:0,9.44
node-3,node-1:0,5.63
node-3,node-4:0,8.48
node-3,node-5:0,8.50
node-3,node-6:0,1.36
node-4,node-0:0,7.69
node-4,node-1:0,6.23
node-4,node-4:0,9.35
node-4,node-5:0,8.87
node-4,node-6:0,1.33
node-5,node-0:0,6.92
node-5,node-1:0,5.97
node-5,node-4:0,8.76
node-5,node-5:0,9.74
node-5,node-6:0,1.07
node-6,node-0:0,9.38
node-6,node-1:0,6.15
node-6,node-4:0,8.49
node-6,node-5:0,8.49
node-6,node-6:0,2.19""",
    },
    {
        "committee": [1, 0, 1, 1, 1, 1, 0],
        "latencies_csv": """\
process,broadcast_id,latency_ms
node-0,node-1:0,10005.35
node-0,node-2:0,10011.26
node-0,node-3:0,10007.16
node-0,node-4:0,10002.87
node-0,node-5:0,10002.21
node-1,node-1:0,10006.48
node-1,node-2:0,10010.47
node-1,node-3:0,10004.91
node-1,node-4:0,10002.40
node-1,node-5:0,10002.34
node-2,node-1:0,10004.80
node-2,node-2:0,10013.50
node-2,node-3:0,10005.38
node-2,node-4:0,10003.17
node-2,node-5:0,10001.52
node-3,node-1:0,10005.28
node-3,node-2:0,10011.77
node-3,node-3:0,10009.07
node-3,node-4:0,10002.80
node-3,node-5:0,10001.49
node-4,node-1:0,10004.47
node-4,node-2:0,10010.78
node-4,node-3:0,10005.35
node-4,node-4:0,10004.27
node-4,node-5:0,10001.46
node-5,node-1:0,10004.47
node-5,node-2:0,10010.41
node-5,node-3:0,10004.72
node-5,node-4:0,10002.98
node-5,node-5:0,10003.14
node-6,node-1:0,10005.06
node-6,node-2:0,10010.41
node-6,node-3:0,10004.65
node-6,node-4:0,10002.65
node-6,node-5:0,10000.82""",
    },
    {
        "committee": [0, 1, 0, 1, 1, 1, 1],
        "latencies_csv": """\
process,broadcast_id,latency_ms
node-0,node-1:0,2.05
node-0,node-2:0,1.17
node-0,node-3:0,1.00
node-0,node-4:0,3.24
node-0,node-5:0,3.01
node-1,node-1:0,6.18
node-1,node-2:0,1.56
node-1,node-3:0,1.26
node-1,node-4:0,4.14
node-1,node-5:0,3.50
node-2,node-1:0,2.00
node-2,node-2:0,1.68
node-2,node-3:0,1.09
node-2,node-4:0,3.95
node-2,node-5:0,3.02
node-3,node-1:0,3.34
node-3,node-2:0,1.31
node-3,node-3:0,1.46
node-3,node-4:0,3.81
node-3,node-5:0,3.47
node-4,node-1:0,3.34
node-4,node-2:0,1.34
node-4,node-3:0,1.36
node-4,node-4:0,6.15
node-4,node-5:0,3.31
node-5,node-1:0,5.03
node-5,node-2:0,1.45
node-5,node-3:0,1.59
node-5,node-4:0,3.77
node-5,node-5:0,6.96
node-6,node-1:0,3.33
node-6,node-2:0,1.40
node-6,node-3:0,1.43
node-6,node-4:0,3.74
node-6,node-5:0,3.26""",
    },
    # ----- PASTE NEXT EPOCH HERE -----
    # {
    #     "committee": [1, 1, 1, 0, 0, 1, 1],
    #     "latencies_csv": """\
    # process,broadcast_id,latency_ms
    # ...""",
    # },
]


# ============================================================
# IMPLEMENTATION
# ============================================================

def parse_latencies(csv_text: str) -> dict[str, dict[int, float]]:
    """Parse CSV into {broadcast_id: {process_idx: latency}}."""
    reader = csv.DictReader(io.StringIO(csv_text.strip()))
    broadcasts: dict[str, dict[int, float]] = defaultdict(dict)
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
        # Not enough reports to trim, just take median
        return float(np.median(values))
    trimmed = values[f : len(values) - f]
    return float(np.median(trimmed))


def aggregate_epoch_latency(epoch: dict, f: int) -> float:
    """
    For one epoch: robustly aggregate each broadcast's latency across
    process reports, then take median across broadcasts.
    Returns a single scalar latency for the epoch.
    """
    broadcasts = parse_latencies(epoch["latencies_csv"])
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

    Args:
        beta: per-process estimated latency impact
        sigma: per-process uncertainty from ridge regression
        n_epochs: total epochs so far
        times_in_committee: how many epochs each process was in a committee
        c_explore: exploration constant
    """
    # Count-based scaling: processes observed less get bigger bonus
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
    # Rank: ascending score = most preferred
    ranking = np.argsort(scores).tolist()

    committees = {}
    for name, size in committee_sizes.items():
        # Take the `size` best-scoring processes
        committees[name] = sorted(ranking[:size])

    # Build binary vector
    in_any = set()
    for members in committees.values():
        in_any.update(members)
    committee_vector = [1 if i in in_any else 0 for i in range(n_processes)]

    return {
        "committees": committees,
        "committee_vector": committee_vector,
        "ranking": ranking,
    }


def run_optimizer():
    """Main entry point. Processes all epochs and outputs next configuration."""
    n_epochs = len(EPOCHS)

    print("=" * 60)
    print(f"  UCB Committee Optimizer — Epoch {n_epochs}")
    print("=" * 60)
    print(f"  N={N}, f={f}, Q={Q}, C_explore={C_EXPLORE}")
    print(f"  Committee sizes: {COMMITTEE_SIZES}")
    print()

    # ------------------------------------------------------------------
    # Step 1: Aggregate latencies
    # ------------------------------------------------------------------
    print("--- Step 1: Robust Latency Aggregation ---")
    y_values = []
    for i, epoch in enumerate(EPOCHS):
        lat = aggregate_epoch_latency(epoch, f)
        y_values.append(lat)
        print(f"  Epoch {i+1}: aggregated latency = {lat:.3f} ms")
    print()

    X = np.array([e["committee"] for e in EPOCHS], dtype=float)
    y = np.array(y_values)

    # ------------------------------------------------------------------
    # Step 2: Fit ridge regression
    # ------------------------------------------------------------------
    print("--- Step 2: Ridge Regression ---")
    beta, sigma, s2 = fit_ridge(X, y, LAMBDA_REG)

    print(f"  Residual variance: {s2:.6f}")
    print(f"  {'Process':<10} {'β (impact)':<14} {'σ (uncertainty)':<18} {'in committee'}")
    times_in_committee = np.sum(X, axis=0)
    for i in range(N):
        marker = f"  {int(times_in_committee[i])}/{n_epochs} epochs"
        print(f"  node-{i:<5} {beta[i]:>+10.4f}    {sigma[i]:>10.4f}        {marker}")
    print()

    # ------------------------------------------------------------------
    # Step 3: Compute UCB scores
    # ------------------------------------------------------------------
    print("--- Step 3: UCB Scores ---")
    scores = compute_ucb_scores(beta, sigma, n_epochs, times_in_committee, C_EXPLORE)

    print(f"  {'Process':<10} {'score':<12} {'interpretation'}")
    score_ranking = np.argsort(scores)
    for i in score_ranking:
        if scores[i] < 0:
            interp = "← explore/good"
        elif scores[i] < np.median(scores):
            interp = "← moderate"
        else:
            interp = "← suspicious"
        print(f"  node-{i:<5} {scores[i]:>+10.4f}    {interp}")
    print()

    # ------------------------------------------------------------------
    # Step 4: Select new committees
    # ------------------------------------------------------------------
    print("--- Step 4: New Committee Configuration ---")
    result = select_committees(scores, COMMITTEE_SIZES, N)

    for name, members in result["committees"].items():
        member_str = ", ".join(f"node-{m}" for m in members)
        print(f"  {name:<10}: [{member_str}]")

    print()
    print(f"  Committee vector (paste into next epoch):")
    print(f"    {result['committee_vector']}")
    print()

    print(f"  Process ranking (best → worst):")
    ranking_str = " → ".join(f"node-{r}" for r in result["ranking"])
    print(f"    {ranking_str}")
    print()

    # ------------------------------------------------------------------
    # Suspicion summary
    # ------------------------------------------------------------------
    print("--- Suspicion Summary ---")
    # Processes ranked worst (highest beta, low uncertainty) are most suspicious
    # Only flag if we have enough data
    if n_epochs >= 3:
        suspicious = [
            i for i in range(N)
            if beta[i] > 0 and sigma[i] < abs(beta[i])
        ]
        if suspicious:
            suspicious = sorted(suspicious, key=lambda i: -beta[i])
            for i in suspicious:
                print(f"  ⚠  node-{i}: β={beta[i]:+.4f}, σ={sigma[i]:.4f} "
                      f"— consistently increases latency")
        else:
            print("  No processes flagged yet.")
    else:
        print(f"  Need ≥3 epochs for reliable suspicion estimates "
              f"(currently {n_epochs}).")

    print()
    print("=" * 60)
    print("  NEXT STEP: Use the committee vector above for your next")
    print("  epoch, then paste the new latencies into EPOCHS and rerun.")
    print("=" * 60)


if __name__ == "__main__":
    run_optimizer()