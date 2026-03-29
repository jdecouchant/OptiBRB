import json
import os
import sys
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
# EPOCH DATA — loaded from epochs.json
# ============================================================
EPOCHS_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "epochs.json")


def load_epochs(path: str) -> list[dict]:
    """Load epoch data from JSON file, reading latency CSVs from disk."""
    with open(path) as fh:
        raw = json.load(fh)

    epochs = []
    for entry in raw:
        with open(entry["latencies_csv"]) as csv_fh:
            latencies_csv = csv_fh.read()
        epochs.append({
            "committee": entry["committee"],
            "latencies_csv": latencies_csv,
        })
    return epochs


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
    epochs_file = sys.argv[1] if len(sys.argv) > 1 else EPOCHS_FILE
    EPOCHS = load_epochs(epochs_file)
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