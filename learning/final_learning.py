import argparse
import sys
import os
import csv
import xgboost as xgb
import math
import hashlib

from collections import defaultdict

import numpy as np
import pandas as pd

# CONSTANTS
BOOTSTRAPPING_THRESHOLD = 10
EPSILON_FLOOR = 0.05
NUMBER_OF_COMMITTEES = 50
ALL_METRICS = (
    "echo_participation_rate",
    "q_echo_participation_rate",
    "ready_participation_rate",
    "equiv",
    "observed",
    "recovery_rate",
    "avg_echo_latency",
    "avg_q_echo_latency",
    "avg_ready_latency",
    "echo_jitter",
    "q_echo_jitter",
    "ready_jitter"
)

BASELINE_REC = 0.05
BASELINE_ECHO_LAT = 50.0             # ms — measure during bootstrap
BASELINE_QECHO_LAT = 80.0
BASELINE_READY_LAT = 120.0
BASELINE_JIT = 30.0
CONFIDENCE_SCALE = 50                # observations to reach ~63% confidence


def format_committee(committee: list[int]) -> list[str]:
    assert(len(committee) == N)
    ans = []
    for i, elem in enumerate(committee):
        if elem == 1:
            ans.append(f'node-{i}')
    return ans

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

def get_epoch_files(learning_dir: str) -> list[tuple[int, str, str, str]]:
    """Return sorted (epoch_num, latency_csv, config_csv, observation path) triples."""
    out: list[tuple[int, str, str, str]] = []
    for name in os.listdir(learning_dir):
        if not name.startswith("latency_") or not name.endswith(".csv"):
            continue
        try:
            n = int(name[len("latency_"):-len(".csv")])
        except ValueError:
            continue
        latency_csv = os.path.join(learning_dir, f"latency_{n}.csv")
        config_csv = os.path.join(learning_dir, f"config_{n}.csv")
        observations_path = os.path.join(learning_dir, f"observations_{n}.csv")
        if not os.path.exists(config_csv):
            raise FileNotFoundError(f"missing config sidecar for {latency_csv}")
        if not os.path.isdir(observations_path):
            raise FileNotFoundError(f"missing observations directory for {observations_path}")
        out.append((n, latency_csv, config_csv, observations_path))
    out.sort(key=lambda t: t[0])
    return out

def parse_committee(config_csv: str) -> list[int]:
    """Read config CSV and return a binary committee vector [0/1, ...]."""
    cfg = pd.read_csv(config_csv)
    mask = cfg["in_committee"].astype(str).str.lower().isin(["true", "1"])
    return [1 if m else 0 for m in mask]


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

def prepare_data_and_train_xgboost(observations: list[tuple[int, str, str, str]]) -> xgb.XGBRegressor:
    X_rows = []
    y_values = []
    for _, latency_csv, config_csv, _ in observations:
        committee = parse_committee(config_csv)
        latencies = parse_latencies(latency_csv)
        X_curr, y_curr = build_training_data(committee, latencies)
        X_rows.extend(X_curr)
        y_values.extend(y_curr)

    X = np.array(X_rows, dtype=float)
    y = np.array(y_values)

    model = xgb.XGBRegressor(n_estimators=100, max_depth=4, learning_rate=0.1)
    model.fit(X, y)
    return model

def parse_node_idx(s: str):
    """Parse 'node-5' or 't0-node-5' into 5; return None on failure."""
    if not s:
        return None
    parts = s.rsplit("-", 1)
    if len(parts) < 2:
        return None
    try:
        return int(parts[1])
    except ValueError:
        return None

def parse_float_or_none(s: str):
    """Parse a CSV cell. Returns None for empty / 'nan' / unparseable."""
    if s is None:
        return None
    t = s.strip()
    if not t or t.lower() in ("nan", "n/a", "none"):
        return None
    try:
        v = float(t)
    except ValueError:
        return None
    if math.isnan(v):
        return None
    return v

def parse_observations(observations: list[tuple[int, str, str, str]]):
    """
    Output: epoch -> observer -> target -> metric -> value
    """
    raw = defaultdict(lambda: defaultdict(lambda: defaultdict(lambda: defaultdict(list))))
    for epoch, _, _, obs_dir in observations:
        for fname in sorted(os.listdir(obs_dir)):
            if not fname.endswith(".csv"):
                continue
            path = os.path.join(obs_dir, fname)
            try:
                with open(path, newline="") as fh:
                    reader = csv.DictReader(fh)
                    for row in reader:
                        # Filter: Only process rows with epoch == "0"
                        row_epoch = row.get("epoch", None)
                        if row_epoch is None or str(row_epoch).strip() != "0":
                            continue
                        observer = parse_node_idx(row.get("id", ""))
                        target = parse_node_idx(row.get("target", ""))
                        if observer is None or target is None or observer == target:
                            continue
                        for col in ALL_METRICS:
                            # TODO: Think how to handle these None.
                            v = parse_float_or_none(row.get(col, ""))
                            if v is None:
                                continue
                            raw[epoch][observer][target][col].append(v)
            except (OSError, csv.Error) as e:
                print(f"[final] warning: failed to parse {path}: {e}", file=sys.stderr)
                continue
    return raw


def aggregate_observations(observations):
    """
    For each epoch and each target:
      For each metric:
        - Collect all observers' observations on this target and metric.
        - If len(values) >= 2*F+1:
            - Sort values, remove top F and bottom F.
            - Take median of remaining.
        - Store the result under aggregated_observations[epoch][target][metric].
    Returns: defaultdict(epoch -> target -> metric -> value)
    """
    aggregated_observations = defaultdict(lambda: defaultdict(dict))
    for epoch in observations:
        for target in range(N):
            for metric in ALL_METRICS:
                values = []
                for observer in range(N):
                    if observer == target:
                        continue
                    values.extend(observations[epoch][observer][target][metric])
                if len(values) >= 2 * F + 1:
                    trimmed = sorted(values)
                    trimmed = trimmed[F:len(trimmed)-F]
                    median = np.median(trimmed)
                    aggregated_observations[epoch][target][metric] = median
    return aggregated_observations


def sigmoid(z):
    return 1.0 / (1.0 + math.exp(-z))


def shape_pos(x, x0, tau):
    """Higher x → higher score. For participation rates."""
    if x is None or math.isnan(x):
        return None  # signal "no data"
    return sigmoid((x - x0) / tau)


def shape_neg(x, x0, tau, missing_score=0.05):
    """Lower x → higher score. For latency, jitter, recovery_rate."""
    if x is None or math.isnan(x):
        return None
    if x >= 9999999:                 # explicit "tried, failed" sentinel
        return missing_score
    return sigmoid(-(x - x0) / tau)


def compute_reputation(aggregated_observations) -> np.ndarray:
    """
    Input: defaultdict(epoch -> target -> metric -> value)
    """
    trust = np.full(N, 1 - (N / F), dtype=float)
    for epoch in aggregated_observations:
        for j in range(N):
            agg_j = aggregated_observations[epoch].get(j, {})
            if agg_j.get("equiv", 0) == 1:
                trust[j] = 0.0
                continue
            
            s_echo = shape_pos(aggregated_observations[epoch][j]["echo_participation_rate"], 0.75, 0.07)
            s_qecho = shape_pos(aggregated_observations[epoch][j]["q_echo_participation_rate"], 0.75, 0.07)
            s_ready = shape_pos(aggregated_observations[epoch][j]["ready_participation_rate"], 0.80, 0.05)

            s_rec = shape_neg(aggregated_observations[epoch][j]["recovery_rate"], BASELINE_REC, 0.05)

            s_lat_echo  = shape_neg(aggregated_observations[epoch][j]["avg_echo_latency"],  BASELINE_ECHO_LAT,  BASELINE_ECHO_LAT  * 0.5)
            s_lat_qecho = shape_neg(aggregated_observations[epoch][j]["avg_q_echo_latency"], BASELINE_QECHO_LAT, BASELINE_QECHO_LAT * 0.5)
            s_lat_ready = shape_neg(aggregated_observations[epoch][j]["avg_ready_latency"], BASELINE_READY_LAT, BASELINE_READY_LAT * 0.5)

            s_jit_echo  = shape_neg(aggregated_observations[epoch][j]["echo_jitter"],  BASELINE_JIT, BASELINE_JIT * 0.7)
            s_jit_qecho = shape_neg(aggregated_observations[epoch][j]["q_echo_jitter"], BASELINE_JIT, BASELINE_JIT * 0.7)
            s_jit_ready = shape_neg(aggregated_observations[epoch][j]["ready_jitter"], BASELINE_JIT, BASELINE_JIT * 0.7)

            components = [
                # (score, weight)
                (s_echo,      1.0),
                (s_qecho,     1.0),
                (s_ready,     1.2),  # most reliable, slightly higher weight
                (s_rec,       0.8),  # statistical, not direct
                (s_lat_echo,  0.3),
                (s_lat_qecho, 0.3),
                (s_lat_ready, 0.3),
                (s_jit_echo,  0.2),
                (s_jit_qecho, 0.2),
                (s_jit_ready, 0.2),
            ]

            log_sum = 0.0
            weight_sum = 0.0
            for score, weight in components:
                if score is None:
                    continue                             # skip missing — don't penalize
                score = max(score, 1e-6)                 # avoid log(0)
                log_sum += weight * math.log(score)
                weight_sum += weight

            if weight_sum == 0:
                trust[j] = 1 - (F / N)                       # nothing observed — use prior

            raw_trust = math.exp(log_sum / weight_sum)

            # ============================================================
            # Confidence blending — cold-start handling
            # ============================================================
            observed = aggregated_observations[epoch][j]["observed"]
            confidence = 1.0 - math.exp(-observed / CONFIDENCE_SCALE)
            
            trust[j] = confidence * raw_trust + (1 - confidence) * (1 - (F / N))
    return trust


def prepare_data_and_get_reputation(observations: list[tuple[int, str, str, str]]) -> np.ndarray:
    parsed_observations = parse_observations(observations)
    aggregated_observations = aggregate_observations(parsed_observations)
    return compute_reputation(aggregated_observations)


def hash_seed(*parts) -> int:
    h = hashlib.sha256("|".join(str(p) for p in parts).encode()).digest()[:4]
    return int.from_bytes(h, "big")

def committee_sample(reputation: np.ndarray, seed: int) -> list[list[int]]:
    """Efraimidis-Spirakis weighted random sampling without replacement.
    Each node i gets key k_i = u_i ** (1 / w_i); top-k by k_i are selected.
    Returns a binary mask of length n with exactly k ones."""
    Q = int(math.ceil((N + F + 1) / 2))
    committees = []
    rng = np.random.default_rng(seed)
    for _ in range(NUMBER_OF_COMMITTEES):
        weights = np.maximum(reputation, EPSILON_FLOOR)
        # Use log-space for numerical stability with small weights.
        # log(u) / w is monotonic with u^(1/w) for u in (0, 1); both rank the same.
        u = rng.random(N)
        # Avoid log(0).
        u = np.clip(u, 1e-12, 1.0)
        keys = np.log(u) / weights
        # Top-k = largest keys.
        selected = np.argsort(keys)[-Q:]
        mask = [0] * N
        for i in selected:
            mask[int(i)] = 1
        committees.append(mask)
    return committees

def get_best_committee(reputation: np.ndarray, model: xgb.XGBRegressor, seed: int, epoch: int) -> list[int]:
    """
    Generate NUMBER_OF_COMMITTEES committees based on the processes' reputation.
    Evaluate committees performance using the XGBoost model.
    """
    candidate_committees = committee_sample(reputation, hash_seed(seed, epoch))
    X_candidates = np.array(candidate_committees, dtype=float)
    predicted_latencies = model.predict(X_candidates)

    return candidate_committees[np.argmin(predicted_latencies)]

def run_pipeline(learning_dir: str, window_size: int, seed: int) -> list[int]:
    rng = np.random.default_rng(seed=seed)
    observations = get_epoch_files(learning_dir)
    if not observations:
        raise ValueError(f"no observations found in {learning_dir}")

    n_epochs = len(observations)
    current_epoch = observations[-1][0]
    if current_epoch < BOOTSTRAPPING_THRESHOLD - 1:
        print(f"Bootstrapping period. Current epoch {current_epoch} < {BOOTSTRAPPING_THRESHOLD} (BOOTSTRAPPING_THRESHOLD).")
        return generate_bootstrap_committee(n_epochs, rng)

    # Keep the observations within the current window.
    observations = observations[-window_size:]

    # 1. Prepare training data (latency) and train XGBoost
    model = prepare_data_and_train_xgboost(observations)

    # 2. Prepare local observations and execute the reputation system.
    reputation = prepare_data_and_get_reputation(observations)

    # 3. Get best committee for the next epoch
    best_committee = get_best_committee(reputation, model, seed, current_epoch)

    return best_committee

def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--learning_dir", required=True, help="directory with latency_*.csv and config_*.csv")
    parser.add_argument("--window_size", type=int, default=10)
    parser.add_argument("--n", type=int, default=5)
    parser.add_argument("--f", type=int, default=1)
    parser.add_argument("--seed", type=int, default=42, help="seed for the numpy RNG")
    args = parser.parse_args(argv)
    
    global N, F, Q
    N = args.n
    F = args.f
    Q = int(np.ceil((N + F + 1) / 2))
    assert N >= 3 * F + 1, "N needs to be at least 3f+1. Failing."

    committee = run_pipeline(args.learning_dir, args.window_size, args.seed)
    print(f"Suggested committee: {format_committee(committee)}")
    return 0

if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))