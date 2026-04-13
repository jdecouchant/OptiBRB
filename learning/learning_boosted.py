import argparse
import csv
import os
from collections import defaultdict
import xgboost as xgb
import shap
import sys

from sklearn.linear_model import Ridge

import numpy as np
import pandas as pd

BOOTSTRAPPING_THRESHOLD = 10
TAU_INIT = 1.0                    # initial softmax temperature                                                                                                             │
TAU_MIN = 0.05                    # minimum temperature                                                                                                                     │
TAU_DECAY = 0.95                  # per-epoch decay rate
NUM_CANDIDATES = 50               # surrogate evaluation candidates
PREDICTED_VS_ACTUAL_LATENCY_ERROR = 0.2
EXPLORATION_PROBABILITY = 0.10
SHOULD_SHADOW = False
NUM_BOOTSTRAP_MODELS = 10

DEBUG_ENABLED = True

N: int = 0
F: int = 0
Q: int = 0

def get_epoch_files(learning_dir: str) -> list[tuple[int, str, str]]:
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

def parse_latencies(csv_path: str) -> dict[int, list[float]]:
    """Parse latency CSV into {process_idx: [latencies]}."""
    process_latencies: dict[int, list[float]] = defaultdict(list)
    with open(csv_path) as fh:
        reader = csv.DictReader(fh)
        for row in reader:
            proc_idx = int(row["process"].split("-")[1])
            latency = float(row["latency_ms"])
            process_latencies[proc_idx].append(latency)
    return dict(process_latencies)

def parse_committee(config_csv: str) -> list[int]:
    """Read config CSV and return a binary committee vector [0/1, ...]."""
    cfg = pd.read_csv(config_csv)
    mask = cfg["in_committee"].astype(str).str.lower().isin(["true", "1"])
    return [1 if m else 0 for m in mask]

def aggregate_latencies_per_epoch(latencies: dict[int, list[float]]) -> float:
    """
    For an epoch, take each process median of the reported latencies and then take the coordinate-wise trimmed median of the medians.
    Returns a single scalar latency for the epoch.
    """
    assert(len(latencies.keys()) >= 2 * F + 1)
    median_latency_per_process = []
    for proc in latencies.keys():
        latencies_for_proc = sorted(latencies[proc])
        median_latency_per_process.append(float(np.median(latencies_for_proc)))
    sorted_median_latency_per_process = sorted(median_latency_per_process)
    trimmed_latencies = sorted_median_latency_per_process[F : len(sorted_median_latency_per_process) - F]
    return float(np.median(trimmed_latencies))

def build_training_data(committee: list[bool], latencies: dict[int, list[float]]) -> tuple[list[list[int]], list[float]]:
    X = []
    y = []
    X.append(committee)
    y.append(aggregate_latencies_per_epoch(latencies))
    return X, y

def format_committee(committee: list[int]) -> list[str]:
    assert(len(committee) == N)
    ans = []
    for i, elem in enumerate(committee):
        if elem == 1:
            ans.append(f'node-{i}')
    return ans

def train_model_xgboost(X: np.ndarray, y: np.ndarray) -> xgb.XGBRegressor:
    model = xgb.XGBRegressor(
        n_estimators=100,
        max_depth=4,
        learning_rate=0.1,
    )
    weights = np.exp(np.linspace(-2.0, 0.0, len(y)))
    model.fit(X, y, sample_weight=weights)
    return model

def train_model_linear_regression(X: np.ndarray, y: np.ndarray) -> Ridge:
    lambda_reg = 1.0
    
    model = Ridge(alpha=lambda_reg, fit_intercept=True)
    model.fit(X, y)
    
    return model

def compute_suspicion_scores_xgboost(model: xgb.XGBRegressor, X: np.ndarray) -> np.ndarray:
    explainer = shap.TreeExplainer(model)
    shap_values = explainer.shap_values(X)  # shape (num_samples, N)

    scores = np.zeros(N)
    for i in range(N):
        mask = X[:, i] == 1
        if mask.any():
            scores[i] = np.mean(shap_values[mask, i])
        # else: stays 0.0 — no data for this process

    # Normalize scores
    mean = np.mean(scores)
    std = np.std(scores)
    if std > 0:
        scores = (scores - mean) / std

    return scores

def compute_suspicion_scores_linear_regression(model: Ridge, X: np.ndarray) -> np.ndarray:
    explainer = shap.LinearExplainer(model, X)
    shap_values = explainer.shap_values(X)  # shape (num_samples, N)

    scores = np.zeros(N)
    for i in range(N):
        mask = X[:, i] == 1
        if mask.any():
            scores[i] = np.mean(shap_values[mask, i])
        # else: stays 0.0 — no data for this process

    # Normalize scores
    mean = np.mean(scores)
    std = np.std(scores)
    if std > 0:
        scores = (scores - mean) / std

    return scores

def is_exploration_epoch(epoch: int) -> bool:
    epoch_rng = np.random.default_rng(seed=epoch * 31337)
    return epoch_rng.random() < EXPLORATION_PROBABILITY

def generate_exploration_committee(epoch: int, X_rows: list[list[int]]) -> list[int]:
    epoch_rng = np.random.default_rng(seed=epoch * 31337 + 1)
    appearances = np.sum(np.array(X_rows, dtype=int), axis=0)
    weights = 1.0 / (1.0 + appearances)
    probabilities = weights / weights.sum()
    selected = epoch_rng.choice(N, size=Q, replace=False, p=probabilities)
    committee = np.zeros(N, dtype=int)
    committee[selected] = 1
    return committee.tolist()

def generate_bootstrap_committee(n_epochs: int, rng: np.random.Generator) -> list[int]:
    latest_committee = []
    appearances = np.zeros(N, dtype=int)
    for _ in range(n_epochs):
        weights = 1.0 / (1.0 + appearances)
        probabilities = weights / weights.sum()

        selected = rng.choice(N, size=Q, replace=False, p=probabilities)

        committee = np.zeros(N, dtype=int)
        committee[selected] = 1

        appearances[selected] += 1    
        latest_committee = committee.tolist()
    
    return latest_committee;

def sample_committee_softmax(suspicion_scores: np.ndarray, tau: float, rng: np.random.Generator) -> list[int]:
    logits = -suspicion_scores / tau
    logits -= np.max(logits)  # numerical stability
    weights = np.exp(logits)
    probabilities = weights / weights.sum()

    selected = rng.choice(N, size=Q, replace=False, p=probabilities)

    committee = np.zeros(N, dtype=int)
    committee[selected] = 1
    return committee.tolist()

def propose_best_committee(
    model: xgb.XGBRegressor,
    suspicion_scores: np.ndarray,
    tau: float,
    rng: np.random.Generator,
    num_candidates: int,
    last_committee: list[int],
    last_committee_latency: float
) -> tuple[list[int], float]:
    candidates = [sample_committee_softmax(suspicion_scores, tau, rng) for _ in range(num_candidates)]
    X_candidates = np.array(candidates, dtype=float)
    predicted_latencies = model.predict(X_candidates)

    if DEBUG_ENABLED:
        print("DEBUG ONLY: generated candidate, predicted latency")
        for i, (candidate, latency) in enumerate(zip(candidates, predicted_latencies)):
            print(f"{i}: {candidate}, {latency:.2f}")
        print("\n")

    best_idx = np.argmin(predicted_latencies)
    print(f"During committee generation, committee {candidates[best_idx]} yielded the best average predicted latency: {predicted_latencies[best_idx]:.2f}ms.\n")
    
    if predicted_latencies[best_idx] >= 0.9 * last_committee_latency:
        print(f"New committee yields a predicted latency which is not significantly better than the previous recorded latency ({predicted_latencies[best_idx]:.2f} >= 0.9 * {last_committee_latency:.2f} = {(0.9 * last_committee_latency):.2f}).\nKeeping the same committee, that is, {last_committee}.\n")
        return last_committee, last_committee_latency
    
    improvement_percent = 100.0 * (last_committee_latency - predicted_latencies[best_idx]) / last_committee_latency
    print(f"New committee yields a better predicted latency than the previous recorded latencies (predicted latency: {predicted_latencies[best_idx]:.2f}, previous recorded latency: {last_committee_latency:.2f}).\nThis yields an improvement of {improvement_percent:.2f}%.\nChoosing the new committee.")
    return candidates[best_idx], predicted_latencies[best_idx]

def compute_temperature(epoch: int, bootstrapping_threshold: int) -> float:
    return max(TAU_INIT * (TAU_DECAY ** (epoch - bootstrapping_threshold)), TAU_MIN)

def compareResults(suspicion_scores_xgboost: np.ndarray, xgboost_committee: list[int], xgboost_latency: float, suspicion_scores_linear_regression: np.ndarray, linear_regression_committee: list[int], linear_regression_latency: float):
    print("=== XGBoost ===")
    print(f"Suspicion scores: {suspicion_scores_xgboost}")
    print(f"Top candidate: {xgboost_committee}, predicted latency: {xgboost_latency:.2f}\n")

    print("=== Linear Regression ===")
    print(f"Suspicion scores: {suspicion_scores_linear_regression}")
    print(f"Top candidate: {linear_regression_committee}, predicted latency: {linear_regression_latency:.2f}\n")


def train_bootstrap_ensemble(
    X: np.ndarray,
    y: np.ndarray,
    rng: np.random.Generator,
) -> list[xgb.XGBRegressor]:
    """Train B XGBoost models, each on a bootstrap resample of (X, y).

    Recency weighting is preserved: we resample rows with replacement
    using the same exponential weights you already use, so newer epochs
    are more likely to appear in each replica's training set.
    """
    n = len(y)
    recency_weights = np.exp(np.linspace(-2.0, 0.0, n))
    recency_probs = recency_weights / recency_weights.sum()

    models = []
    for _ in range(NUM_BOOTSTRAP_MODELS):
        # Weighted bootstrap: newer samples more likely to be drawn.
        idx = rng.choice(n, size=n, replace=True, p=recency_probs)
        X_boot, y_boot = X[idx], y[idx]
        model = xgb.XGBRegressor(n_estimators=100, max_depth=4, learning_rate=0.1)
        model.fit(X_boot, y_boot)
        models.append(model)
    return models


def compute_suspicion_scores_sampled(
    models: list[xgb.XGBRegressor],
    X: np.ndarray,
    rng: np.random.Generator,
) -> np.ndarray:
    """Thompson-sample one model from the ensemble and compute SHAP on it.

    This is the key exploration primitive: on different epochs, different
    replicas will be picked, giving different suspicion vectors whenever
    the ensemble disagrees. When the ensemble agrees (stable regime),
    all replicas give roughly the same scores and behavior is consistent.
    """
    sampled_model = rng.choice(models)
    explainer = shap.TreeExplainer(sampled_model)
    shap_values = explainer.shap_values(X)

    scores = np.zeros(N)
    for i in range(N):
        mask = X[:, i] == 1
        if mask.any():
            scores[i] = np.mean(shap_values[mask, i])

    mean, std = np.mean(scores), np.std(scores)
    if std > 0:
        scores = (scores - mean) / std
    return scores


def sample_committee_from_scores(
    suspicion_scores: np.ndarray,
    rng: np.random.Generator,
) -> list[int]:
    """Softmax sampling over nodes, with a FIXED moderate temperature.

    No more decay schedule. The exploration comes from the fact that
    `suspicion_scores` were themselves sampled from the model posterior
    via compute_suspicion_scores_sampled. Temperature here just controls
    how sharply we trust a *given* sampled suspicion vector.
    """
    TAU = 0.5  # fixed; tune empirically, but never decay
    logits = -suspicion_scores / TAU
    logits -= np.max(logits)
    weights = np.exp(logits)
    probabilities = weights / weights.sum()

    selected = rng.choice(N, size=Q, replace=False, p=probabilities)
    committee = np.zeros(N, dtype=int)
    committee[selected] = 1
    return committee.tolist()


def propose_best_committee_thompson(
    models: list[xgb.XGBRegressor],
    suspicion_scores: np.ndarray,
    rng: np.random.Generator,
    num_candidates: int,
    last_committee: list[int],
    last_committee_latency: float,
) -> tuple[list[int], float]:
    """Thompson-sampled candidate scoring.

    For scoring, we sample ONE model from the ensemble and use it to
    score all candidates. Using one model (rather than the ensemble mean)
    is what makes this Thompson sampling rather than just ensemble
    averaging — it preserves the "sample from posterior, then act greedily
    w.r.t. the sample" structure.
    """
    candidates = [
        sample_committee_from_scores(suspicion_scores, rng)
        for _ in range(num_candidates)
    ]
    X_candidates = np.array(candidates, dtype=float)

    # Thompson sample: pick one model, score all candidates with it.
    scoring_model = rng.choice(models)
    sampled_latencies = scoring_model.predict(X_candidates)

    # For logging/debugging, also compute ensemble mean + std.
    all_predictions = np.array([m.predict(X_candidates) for m in models])
    mean_latencies = all_predictions.mean(axis=0)
    std_latencies = all_predictions.std(axis=0)

    if DEBUG_ENABLED:
        print("DEBUG: candidate, sampled_latency, mean±std")
        for i, (c, s, m, sd) in enumerate(
            zip(candidates, sampled_latencies, mean_latencies, std_latencies)
        ):
            print(f"{i}: {c}, sampled={s:.2f}, mean={m:.2f}±{sd:.2f}")

    best_idx = np.argmin(sampled_latencies)
    best_committee = candidates[best_idx]
    best_mean = mean_latencies[best_idx]  # report mean, not sample

    print(f"During committee generation, committee {best_committee} yielded the best average predicted latency (across the bootstrapped models): {best_mean:.2f}ms.\n")

    # Keep your improvement-threshold guard, but compare on ENSEMBLE MEAN,
    # not the sampled prediction (the sample is noisy by design).
    if best_mean >= 0.9 * last_committee_latency:
        print(
            f"New committee predicted mean {best_mean:.2f} not significantly "
            f"better than last {last_committee_latency:.2f}. Keeping previous."
        )
        return last_committee, last_committee_latency

    improvement = 100.0 * (last_committee_latency - best_mean) / last_committee_latency
    print(
        f"New committee: predicted mean latency {best_mean:.2f} "
        f"(sampled: {sampled_latencies[best_idx]:.2f}, "
        f"ensemble std: {std_latencies[best_idx]:.2f}), "
        f"improvement {improvement:.2f}%."
    )
    return best_committee, best_mean


def run_pipeline(learning_dir: str, window_size: int) -> list[int]:
    rng = np.random.default_rng(seed=42)
    files = get_epoch_files(learning_dir)
    if not files:
        raise ValueError(f"no latency_*.csv files found in {learning_dir}")

    # Keep only the last `window_size` epochs.
    n_epochs = len(files)
    current_epoch = n_epochs - 1
    if current_epoch < BOOTSTRAPPING_THRESHOLD:
        print(f"Bootstrapping period. Current epoch {current_epoch} < {BOOTSTRAPPING_THRESHOLD} (BOOTSTRAPPING_THRESHOLD).")
        return generate_bootstrap_committee(n_epochs, rng)

    files = files[-window_size:]

    X_rows = []
    y_values = []
    for _, latency_csv, config_csv in files:
        committee = parse_committee(config_csv)
        latencies = parse_latencies(latency_csv)
        X_curr, y_curr = build_training_data(committee, latencies)
        X_rows.extend(X_curr)
        y_values.extend(y_curr)
    
    X = np.array(X_rows, dtype=float)
    y = np.array(y_values)

    if is_exploration_epoch(current_epoch):
        committee = generate_exploration_committee(current_epoch, X_rows)
        print(f"Exploration epoch (epoch {current_epoch}). Forcing exploration committee: {committee}")
        return committee
    
    # 1. Train model
    ensemble = train_bootstrap_ensemble(X, y, rng)

    # 2. Extract SHAP-based suspicion scores
    # A positive mean SHAP value means inclusion of process i tends to increase latency — that's suspicious.
    suspicion_scores_xgboost = compute_suspicion_scores_sampled(ensemble, X, rng)

    # 3. Thompson-sampled candidate scoring.
    xgboost_committee, xgboost_latency = propose_best_committee_thompson(ensemble, suspicion_scores_xgboost, rng, NUM_CANDIDATES, X_rows[-1], y_values[-1])

    if SHOULD_SHADOW:
        print("\n=== SHADOWING ===\n")
        
        model_linear_regression = train_model_linear_regression(X, y)
        suspicion_scores_linear_regression = compute_suspicion_scores_linear_regression(model_linear_regression, X)
        
        tau = compute_temperature(current_epoch, BOOTSTRAPPING_THRESHOLD)
        linear_regression_committee, linear_regression_latency = propose_best_committee(model_linear_regression, suspicion_scores_linear_regression, tau, rng, NUM_CANDIDATES, X_rows[-1], y_values[-1])
        
        compareResults(suspicion_scores_xgboost, xgboost_committee, xgboost_latency, suspicion_scores_linear_regression, linear_regression_committee, linear_regression_latency)
        
        print("\n=== END OF SHADOWING ===\n")

    return xgboost_committee


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--learning_dir", required=True, help="directory with latency_*.csv and config_*.csv")
    parser.add_argument("--window_size", type=int, default=10)
    parser.add_argument("--n", type=int, default=5)
    parser.add_argument("--f", type=int, default=1)
    args = parser.parse_args(argv)

    # Show the current flag/argument values for debugging and traceability
    print(f"[learning_boosted.py] Arguments:")
    print(f"  learning_dir = {args.learning_dir}")
    print(f"  window_size  = {args.window_size}")
    print(f"  n            = {args.n}")
    print(f"  f            = {args.f}")

    global N, F, Q
    N = args.n
    F = args.f
    Q = int(np.ceil((N + F + 1) / 2))
    assert N >= 3 * F + 1, "N needs to be at least 3f+1. Failing."

    committee = run_pipeline(args.learning_dir, args.window_size)
    print(f"Suggested committee: {format_committee(committee)}")
    return 0

if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))