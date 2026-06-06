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

import pickle
from dataclasses import dataclass, field

# Set in main(); used for trust_scores.csv output.
LEARNING_DIR = None


def _parse_bool(value: str) -> bool:
    if isinstance(value, bool):
        return value
    normalized = value.strip().lower()
    if normalized in {"1", "true", "yes", "on", "t", "y"}:
        return True
    if normalized in {"0", "false", "no", "off", "f", "n"}:
        return False
    raise argparse.ArgumentTypeError(f"invalid boolean: {value!r}")

# CONSTANTS
SHOULD_SHADOW = True
BOOTSTRAPPING_THRESHOLD = 5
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
    "ready_jitter",
    "wrong_content"
)

BASELINE_REC = 0.05
BASELINE_ECHO_LAT = 50.0             # ms — measure during bootstrap
BASELINE_QECHO_LAT = 80.0
BASELINE_READY_LAT = 120.0
BASELINE_JIT = 30.0
CONFIDENCE_SCALE = 50                # observations to reach ~63% confidence

# === Drift detection ============================================
# After each epoch e, train XGBoost on [e-W, .., e-1], predict latency
# for the committee used in e, compare to registered median latency.
# Relative error > threshold => drift; reactive window + πBO reset follow.
#
# State persisted to <learning_dir>/drift_state.pkl. Legacy pht_state.pkl
# is migrated on load.
DRIFT_STATE_FILE = "drift_state.pkl"
DRIFT_LEGACY_STATE_FILE = "pht_state.pkl"
DRIFT_REL_ERROR_THRESHOLD = 0.3
DRIFT_COOLDOWN_EPOCHS    = 5      # suppress re-triggering within K epochs of last drift
LATENCY_LOG_FILE = "committee_latency_log.csv"  # epoch,predicted_ms,actual_ms


def _latency_log_path(learning_dir: str) -> str:
    return os.path.join(learning_dir, LATENCY_LOG_FILE)


def _read_latency_log(path: str) -> dict[int, dict[str, float | None]]:
    if not os.path.exists(path):
        return {}
    rows: dict[int, dict[str, float | None]] = {}
    with open(path, "r", newline="") as fh:
        reader = csv.DictReader(fh)
        for row in reader:
            if not row:
                continue
            epoch_raw = row.get("epoch", "")
            try:
                epoch = int(epoch_raw)
            except Exception:
                continue
            rows[epoch] = {
                "predicted_ms": parse_float_or_none(row.get("predicted_ms")),
                "actual_ms": parse_float_or_none(row.get("actual_ms")),
            }
    return rows


def _write_latency_log(path: str, rows: dict[int, dict[str, float | None]]) -> None:
    tmp = path + ".tmp"
    with open(tmp, "w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=["epoch", "predicted_ms", "actual_ms"])
        writer.writeheader()
        for epoch in sorted(rows.keys()):
            pred = rows[epoch].get("predicted_ms")
            act = rows[epoch].get("actual_ms")
            writer.writerow({
                "epoch": epoch,
                "predicted_ms": "" if pred is None else f"{pred:.6f}",
                "actual_ms": "" if act is None else f"{act:.6f}",
            })
    os.replace(tmp, path)  # atomic on POSIX


def upsert_predicted_latency_ms(learning_dir: str, epoch: int, predicted_ms: float) -> None:
    path = _latency_log_path(learning_dir)
    rows = _read_latency_log(path)
    rows.setdefault(epoch, {"predicted_ms": None, "actual_ms": None})
    rows[epoch]["predicted_ms"] = float(predicted_ms)
    _write_latency_log(path, rows)


def upsert_actual_latency_ms(learning_dir: str, epoch: int, actual_ms: float) -> None:
    path = _latency_log_path(learning_dir)
    rows = _read_latency_log(path)
    rows.setdefault(epoch, {"predicted_ms": None, "actual_ms": None})
    rows[epoch]["actual_ms"] = float(actual_ms)
    _write_latency_log(path, rows)


def try_record_actual_latency_for_epoch(learning_dir: str,
                                        all_observations: list,
                                        epoch_num: int) -> None:
    """At the end of epoch_num (i.e., once latency/config files exist), persist actual."""
    try:
        epoch_row = next(o for o in all_observations if o[0] == epoch_num)
    except StopIteration:
        return

    _, latency_csv, _, _ = epoch_row
    latencies = parse_latencies(latency_csv)
    if len(latencies) < 2 * F + 1:
        return
    actual = aggregate_latencies_per_epoch(latencies)
    upsert_actual_latency_ms(learning_dir, epoch_num, actual)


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
    
    return latest_committee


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
        observations_path = os.path.join(learning_dir, f"observations_{n}")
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

    # During experiments, we saw that XGBoost started predicted negative latencies (even though training data was positive)
    # Solution - https://datascience.stackexchange.com/questions/82851/negative-values-in-xgboost-regression#:~:text=Would%20mapping%20positive,rather%20than%20numerically
    y = np.log(y + 1)

    model = xgb.XGBRegressor(n_estimators=500, max_depth=3, learning_rate=0.03)
    model.fit(X, y)
    return model


def predict_latency_ms(model: xgb.XGBRegressor, committee: list[int]) -> float:
    log_y = model.predict(np.array([committee], dtype=float))[0]
    return float(np.exp(log_y) - 1)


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
    # return sigmoid((x - x0) / tau)
    return math.exp(-np.abs((x - x0) / tau))


def shape_neg(x, x0, tau, missing_score=0.05, one_sided=False):
    """Lower x → higher score. For latency, jitter, recovery_rate.

    one_sided: when True, values at or below the baseline x0 score a full 1.0
    (being faster than the population baseline is not penalized); only values
    above x0 decay. Used for relative latency scoring so fast nodes saturate
    at 1.0 and the multiplicative performance factor only bites slow nodes.
    The default (symmetric) behavior is unchanged for all other callers.
    """
    if x is None or math.isnan(x):
        return None
    if x >= 9999999:                 # explicit "tried, failed" sentinel
        return missing_score
    if one_sided and x <= x0:
        return 1.0
    # return sigmoid(-(x - x0) / tau)
    return math.exp(-np.abs((x - x0) / tau))


def compute_reputation_v2(aggregated_observations) -> np.ndarray:
    """
    Beta-reputation system with:
      - exponential decay
      - confidence weighting
      - metric shaping

    https://chatgpt.com/c/69fb7735-fde4-83eb-acbb-a3d246f496f5
    """

    # ---- Hyperparameters ----
    alpha = 1.0   # prior positive
    beta = 1.0    # prior negative

    rho = 0.9     # decay for observed nodes
    rho_idle = 0.98  # decay for unobserved nodes

    # Metric weights (safety > performance)
    weights = {
        "echo_participation_rate": 2.0,
        "q_echo_participation_rate": 2.5,
        "ready_participation_rate": 3.0,
        "equiv": 5.0,  # VERY IMPORTANT
        "recovery_rate": 2.5,

        "avg_echo_latency": 1.0,
        "avg_q_echo_latency": 1.0,
        "avg_ready_latency": 1.0,

        "echo_jitter": 0.5,
        "q_echo_jitter": 0.5,
        "ready_jitter": 0.5,

        "wrong_content": 2,
    }

    # ---- Baselines ----
    baselines = {
        "echo_participation_rate": 0.8,
        "q_echo_participation_rate": 0.8,
        "ready_participation_rate": 0.9,

        "recovery_rate": BASELINE_REC,

        "avg_echo_latency": BASELINE_ECHO_LAT,
        "avg_q_echo_latency": BASELINE_QECHO_LAT,
        "avg_ready_latency": BASELINE_READY_LAT,

        "echo_jitter": BASELINE_JIT,
        "q_echo_jitter": BASELINE_JIT,
        "ready_jitter": BASELINE_JIT,

        "wrong_content": 0.0,
    }

    taus = {
        "echo_participation_rate": 0.1,
        "q_echo_participation_rate": 0.1,
        "ready_participation_rate": 0.05,

        "recovery_rate": 0.05,

        "avg_echo_latency": 20.0,
        "avg_q_echo_latency": 30.0,
        "avg_ready_latency": 40.0,

        "echo_jitter": 15.0,
        "q_echo_jitter": 15.0,
        "ready_jitter": 15.0,

        "wrong_content": 0.05
    }

    # ---- Initialize evidence ----
    a = np.ones(N) * alpha
    b = np.ones(N) * beta

    # ---- Process epochs sequentially ----
    for epoch in sorted(aggregated_observations.keys()):
        epoch_data = aggregated_observations[epoch]

        updated_nodes = set()

        for i in range(N):
            if i not in epoch_data:
                continue

            metrics = epoch_data[i]
            updated_nodes.add(i)

            scores = []
            total_weight = 0.0

            # ---- Build quality score q_i ----
            for m in ALL_METRICS:
                if m == "observed":
                    continue
                
                if m not in metrics:
                    continue

                val = metrics[m]

                # Equivocation: hard penalty
                if m == "equiv":
                    if val is not None and val > 0:
                        score = 0.0
                    else:
                        score = 1.0
                elif m in [
                    "echo_participation_rate",
                    "q_echo_participation_rate",
                    "ready_participation_rate",
                ]:
                    score = shape_pos(val, baselines[m], taus[m])
                else:
                    score = shape_neg(val, baselines[m], taus[m])

                if score is None:
                    continue

                w = weights.get(m, 1.0)
                scores.append(w * score)
                total_weight += w

            if total_weight == 0:
                continue

            q_i = sum(scores) / total_weight

            # ---- Confidence estimation ----
            # Approximate confidence via "observed" metric if present
            n_obs = metrics.get("observed", 0)

            if n_obs is None:
                n_obs = 0

            coverage = min(1.0, n_obs / (2 * F + 1))

            # Optional: reduce confidence if equivocation seen
            if metrics.get("equiv", 0) > 0:
                coverage *= 0.5

            eta = coverage

            # ---- Update Beta parameters ----
            a[i] = rho * a[i] + eta * q_i
            b[i] = rho * b[i] + eta * (1.0 - q_i)

        # ---- Decay nodes with no observations ----
        for i in range(N):
            if i not in updated_nodes:
                a[i] *= rho_idle
                b[i] *= rho_idle

    # ---- Final trust ----
    trust = (a) / (a + b)

    # ---- Safety floor ----
    trust = np.clip(trust, EPSILON_FLOOR, 1.0)
    print(f"Epoch {epoch}: SHADOW TRUST")
    for i in range(N):
        print(f"    Process {i}: {trust[i]:.2f}")
    print("\n---------------------------\n")

    return trust


# === New tuning constants ============================================
LAMBDA_DECAY = 0.9                  # Beta decay per epoch (~10-epoch horizon)
LAMBDA_IDLE = 0.95                  # Idle aging when a node was not observed this epoch.
ALPHA_BETA_CAP = 200.0              # cap on alpha + beta (avoid saturation)
ALPHA_BETA_MIN = 1.0                # floor: keeps Beta(1,1) prior alive
BETA_HARD_PENALTY = 50.0            # added to beta on confirmed equivocation
SMALL_COMMITTEE_DISCOUNT = 0.5      # weight haircut when only f+1 observers exist

# This parameter should be tuned based on the number of messages brb-delivered within an epoch.
# A process can observe from 0 to 4 messages from a process for a broadcast id.
# The total number of observations is the previous number multiplied by the number of messages brb-delivered within an epoch.
# For a message-bound epoch (i.e., an epoch is 10 messages brb-delivered), then this number is easy to compute
# For a time-bound epoch (i.e., an epoch is 60 seconds long), then this number is quite hard to compute, because
#   the number of messages brb-delivered within an epoch depends on the inter-process latency,
#   processing speed of the processes etc.
CONFIDENCE_SCALE_OBSERVED = 50
 
# Per-metric shaping: (kind, x0, tau, weight)
# kind = "pos" -> higher value is better (use shape_pos)
# kind = "neg" -> lower value is better  (use shape_neg)
# METRIC_WEIGHTS = {
#     "echo_participation_rate":   ("pos", 1.0, 2.5, 1.0),
#     "q_echo_participation_rate": ("pos", 1.0, 2.5, 1.0),
#     "ready_participation_rate":  ("pos", 1.0, 2.5, 1.0),
#     "recovery_rate":             ("neg", 0.0, 2.5, 5.0),
#     "avg_echo_latency":          ("neg", BASELINE_ECHO_LAT * 1.5,  BASELINE_ECHO_LAT,  0.5),
#     "avg_q_echo_latency":        ("neg", BASELINE_QECHO_LAT * 1.5, BASELINE_QECHO_LAT, 0.5),
#     "avg_ready_latency":         ("neg", BASELINE_READY_LAT * 1.5, BASELINE_READY_LAT, 0.5),
#     "echo_jitter":               ("neg", BASELINE_JIT * 1.5, BASELINE_JIT, 0.5),
#     "q_echo_jitter":             ("neg", BASELINE_JIT * 1.5, BASELINE_JIT, 0.5),
#     "ready_jitter":              ("neg", BASELINE_JIT * 1.5, BASELINE_JIT, 0.5),
#     "wrong_content":             ("neg", 0.0, 2.5, 3.0)
# }
METRIC_WEIGHTS = {
    "echo_participation_rate":   ("pos", 1.0, 0.33, 2.0),
    "q_echo_participation_rate": ("pos", 1.0, 0.33, 2.0),
    "ready_participation_rate":  ("pos", 1.0, 0.33, 2.0),
    "recovery_rate":             ("neg", 0.0, 0.33, 0.75),
    "wrong_content":             ("neg", 0.0, 1.0, 12.0),
    "avg_echo_latency":          ("neg_relative", None, None, 0.5),
    "avg_q_echo_latency":        ("neg_relative", None, None, 0.5),
    "avg_ready_latency":         ("neg_relative", None, None, 0.5),
}

# === Safety / performance partition ==================================
# Trust evidence is computed as safety_score * performance_factor rather than
# one flat weighted average. The safety metrics (participation, recovery,
# wrong_content; equivocation handled separately) catch Byzantine faults and
# saturate at 1.0 for any honest node — so on their own they impose a floor
# that latency can never break through. Splitting them out and combining
# multiplicatively lets the latency-based performance factor pull an
# honest-but-slow node's trust down without weakening Byzantine detection.
#
# PERFORMANCE metrics are the "neg_relative" latency metrics. When none of
# them survive this epoch (e.g. silent nodes produce no latency, or coverage
# dropped them) the performance factor is neutral (1.0) and trust reduces to
# the safety score — i.e. the previous safety-only behavior.
SAFETY_METRICS = {
    "echo_participation_rate",
    "q_echo_participation_rate",
    "ready_participation_rate",
    "recovery_rate",
    "wrong_content",
}
PERF_METRICS = {
    "avg_echo_latency",
    "avg_q_echo_latency",
    "avg_ready_latency",
}
# Floor on the performance factor: perf_factor = PERF_FLOOR + (1-PERF_FLOOR)*p.
# 0.0 => pure multiply (a fully-slow node's evidence is safety * perf). Raise
# it (e.g. 0.3) to stop a single noisy latency epoch from nuking a node.
PERF_FLOOR = 0.0

# === Helpers =========================================================
 
def compute_per_target_relative_scores(
    epoch_data: dict,
) -> dict[int, dict[str, float]]:
    """
    For each "neg_relative" latency metric in METRIC_WEIGHTS:

      1. Per target: trim-median across observers (drop top f and bottom f),
         requires >= 2f+1 observers with a non-NaN value. Targets below the
         threshold are omitted for the metric.

      2. Population baseline x0 = median across surviving per-target values.
         The 9999999 "expected but never received" sentinel is excluded from
         the baseline pool so a few unreachable nodes don't inflate it; the
         sentinel still scores ~0.05 via shape_neg.

      3. Per-target score = shape_neg(target_value, x0, 0.5 * x0,
         one_sided=True): targets at or below the baseline score 1.0, only
         slower-than-baseline targets are penalized.

    Returns {target: {metric: score}}. Absent entries indicate the metric
    had insufficient observer coverage on that target this epoch.

    epoch_data: {observer: {target: {metric: [values]}}}, as produced by
    parse_observations()[epoch].
    """
    result: dict[int, dict[str, float]] = defaultdict(dict)

    for metric, (kind, _, _, _) in METRIC_WEIGHTS.items():
        if kind != "neg_relative":
            continue

        # Step 1: trim-median across observers for each target.
        per_target_value: dict[int, float] = {}
        for target in range(N):
            obs_values: list[float] = []
            for observer in range(N):
                if observer == target:
                    continue
                vals = epoch_data.get(observer, {}).get(target, {}).get(metric, [])
                if not vals:
                    continue
                v = float(np.median(vals))
                if math.isnan(v):
                    continue
                obs_values.append(v)
            if len(obs_values) < 2 * F + 1:
                continue
            obs_values.sort()
            trimmed = obs_values[F:len(obs_values) - F]
            per_target_value[target] = float(np.median(trimmed))

        if not per_target_value:
            continue

        # Step 2: population baseline. Exclude the missing sentinel.
        baseline_pool = [v for v in per_target_value.values() if v < 9999999]
        if not baseline_pool:
            continue
        x0 = float(np.median(baseline_pool))
        if x0 <= 0:
            continue
        tau = 0.5 * x0

        # Step 3: score each surviving target against the baseline. One-sided:
        # being faster than the population baseline is not penalized, so fast
        # nodes saturate at 1.0 and only slow nodes lose performance score.
        for target, value in per_target_value.items():
            score = shape_neg(value, x0, tau, one_sided=True)
            if score is None:
                continue
            result[target][metric] = float(score)

    return dict(result)


def evidence_from_obs(
    obs: dict,
    target_relative_scores: dict[str, float],
) -> tuple[float | None, float, bool]:
    """
    Turn one observer's view of one target in one epoch into a score in
    [0, 1], an evidence weight, and an equivocation flag.

    obs: {metric_name: scalar_value}  (already collapsed across broadcasts)
    target_relative_scores: {metric: score} for "neg_relative" metrics
        already aggregated across observers and normalized against the
        epoch's population baseline (see compute_per_target_relative_scores).
        An absent entry means the metric had insufficient observer coverage
        on this target this epoch and is skipped.

    The score is safety_score * performance_factor:
      - safety_score: weighted mean of the SAFETY_METRICS scores (participation,
        recovery, wrong_content). Saturates at 1.0 for an honest node.
      - performance_factor: weighted mean of the PERF_METRICS scores (relative
        latency), floored by PERF_FLOOR; 1.0 (neutral) when no latency metric
        survived this epoch, so trust falls back to the safety score.
    Combining multiplicatively (rather than one flat weighted average) lets
    latency pull an honest-but-slow node down without diluting the safety
    signal that catches Byzantine faults.

    Returns (score, weight, equiv_flag). score is None when there is
    no usable safety evidence.
    """
    safety_num = 0.0
    safety_den = 0.0
    perf_num = 0.0
    perf_den = 0.0
    for metric, (kind, x0, tau, w) in METRIC_WEIGHTS.items():
        v = obs.get(metric)
        if kind == "neg_relative":
            s = target_relative_scores.get(metric)
            if s is None:
                continue
        elif kind == "pos":
            s = shape_pos(v, x0, tau)
        else:  # "neg"
            s = shape_neg(v, x0, tau)
        if s is None:
            continue
        if metric in PERF_METRICS:
            perf_num += w * s
            perf_den += w
        else:
            safety_num += w * s
            safety_den += w

    if safety_den == 0:
        # No usable safety evidence -> nothing to anchor trust on this epoch.
        return None, 0.0, False

    safety_score = safety_num / safety_den
    # Neutral (1.0) when no latency metric survived, so trust = safety score.
    perf_score = perf_num / perf_den if perf_den > 0 else 1.0
    perf_factor = PERF_FLOOR + (1.0 - PERF_FLOOR) * perf_score

    score = safety_score * perf_factor

    equiv_flag = (obs.get("equiv") or 0) >= 1

    # Evidence weight unchanged in spirit: sum of the metric weights that
    # actually contributed (both groups). Only affects the Beta update
    # magnitude (confidence), not the score direction.
    weight = safety_den + perf_den

    if equiv_flag:
        # This observer is reporting target equivocated -> strong "bad"
        # signal from this observer. Aggregation across observers will
        # decide whether to believe it.
        score = 0.0
        weight = max(weight, 10.0)

    return score, weight, equiv_flag
 
 
def collapse_observer_metric_lists(epoch_data: dict) -> dict:
    """
    parse_observations gives a list of values per (observer, target, metric)
    (one entry per broadcast in the epoch). Collapse each list to a single
    scalar via median, so each observer expresses one opinion per
    (target, metric) per epoch.

    The "list" contains only ONE element, so this median does nothing.
    """
    result = defaultdict(lambda: defaultdict(dict))
    for observer, by_target in epoch_data.items():
        for target, by_metric in by_target.items():
            for metric, values in by_metric.items():
                if values:
                    # There should be only one element, so the median is not useful.
                    result[observer][target][metric] = float(np.median(values))
    return result
 
 
def trust_weighted_median(values: list[float], weights: list[float]) -> float | None:
    """Smallest x such that the cumulative weight is at least half the total."""
    if not values:
        return None
    total = sum(weights)
    if total <= 0:
        return None
    pairs = sorted(zip(values, weights))
    acc = 0.0
    for v, w in pairs:
        acc += w
        if acc >= total / 2.0:
            return v
    return pairs[-1][0]
 
 
def aggregate_target_for_epoch(per_observer: list[tuple[int, float, float, bool]],
                               prev_rep: np.ndarray
                               ) -> tuple[float | None, float, bool]:
    """
    per_observer: list of (observer_id, score, weight, equiv_flag) for one
    target in one epoch.
    Returns (target_score, target_evidence_weight, hard_equiv_flag).
 
    Three regimes by observer count:
      n >= 2f+1: trim f from each end, then trust-weighted mean.
      n >= f+1:  trust-weighted median, halved evidence weight.
      else:      drop (no usable signal).
    """
    if not per_observer:
        return None, 0.0, False
 
    # Equivocation: trip the hard flag only if a trust-weighted majority of
    # observers report it -- a single Byzantine accuser cannot frame an honest
    # target.
    equiv_yes_w = sum(max(EPSILON_FLOOR, prev_rep[o])
                      for o, _, _, eq in per_observer if eq)
    equiv_total_w = sum(max(EPSILON_FLOOR, prev_rep[o])
                        for o, _, _, _ in per_observer)
    hard_equiv = equiv_total_w > 0 and (equiv_yes_w / equiv_total_w) > 0.5
 
    n = len(per_observer)
 
    if n >= 2 * F + 1:
        sorted_obs = sorted(per_observer, key=lambda t: t[1])
        kept = sorted_obs[F:n - F]
        wnum = sum(max(EPSILON_FLOOR, prev_rep[o]) * s * w
                   for o, s, w, _ in kept)
        wden = sum(max(EPSILON_FLOOR, prev_rep[o]) * w
                   for o, _, w, _ in kept)
        if wden == 0:
            return None, 0.0, hard_equiv
        return wnum / wden, wden, hard_equiv
 
    if n >= F + 1:
        # For debugging: print the epoch and processes (observer IDs) in this regime.
        print(f"[aggregate_target_for_epoch] Weighted-median regime in epoch: <EPOCH_PLACEHOLDER>, observers: {[o for o, _, _, _ in per_observer]}")
        return None, 0.0, hard_equiv
        # scores = [s for _, s, _, _ in per_observer]
        # wts    = [max(EPSILON_FLOOR, prev_rep[o]) * w
        #           for o, _, w, _ in per_observer]
        # s_med = trust_weighted_median(scores, wts)
        # total_w = sum(wts)
        # if s_med is None or total_w == 0:
        #     return None, 0.0, hard_equiv
        # return s_med, SMALL_COMMITTEE_DISCOUNT * total_w, hard_equiv
 
    return None, 0.0, hard_equiv


def _aggregation_regime(n_observers: int) -> str:
    if n_observers >= 2 * F + 1:
        return "trim_mean"
    if n_observers >= F + 1:
        return "weighted_median"
    return "none"


def _default_epoch_node_info() -> dict:
    return {
        "n_observers": 0,
        "regime": "none",
        "s_target": None,
        "w_target": None,
        "hard_equiv": False,
        "updated": False,
    }


REPUTATION_STATE_HEADER = [
    "epoch",
    "node",
    "trust",
    "alpha",
    "beta",
    "confidence",
    "prev_rep",
    "s_target",
    "w_target",
    "hard_equiv",
    "n_observers",
    "regime",
    "updated",
    "cap_scaled",
]


def _write_reputation_state_csv(rows: list[list]) -> None:
    path = os.path.join(LEARNING_DIR, "reputation_state.csv")
    with open(path, "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(REPUTATION_STATE_HEADER)
        w.writerows(rows)


def _reputation_state_row(
    epoch: int,
    node: int,
    trust: float,
    alpha: float,
    beta: float,
    prev_rep: float,
    info: dict,
    cap_scaled: bool,
) -> list:
    s = info["s_target"]
    w = info["w_target"]
    return [
        epoch,
        node,
        f"{trust:.6f}",
        f"{alpha:.6f}",
        f"{beta:.6f}",
        f"{alpha + beta:.6f}",
        f"{prev_rep:.6f}",
        "" if s is None else f"{s:.6f}",
        "" if w is None else f"{w:.6f}",
        int(info["hard_equiv"]),
        info["n_observers"],
        info["regime"],
        int(info["updated"]),
        int(cap_scaled),
    ]


def compute_reputation(parsed_observations: dict) -> np.ndarray:
    """
    Input: defaultdict(epoch -> target -> metric -> value)
    """
    """
    Iterate epochs in order, doing trust-weighted aggregation and a
    discounted-Beta update.
 
    parsed_observations: epoch -> observer -> target -> metric -> value
 
    Returns a length-N numpy array of reputations in [0, 1].

    https://claude.ai/chat/9e265543-4498-40a2-bbdc-9b13d32e475f
    """
    alpha = np.ones(N, dtype=float)
    beta  = np.ones(N, dtype=float)
    reputation_state_rows: list[list] = []

    latest_epoch = sorted(parsed_observations.keys())[-1]

    for epoch in sorted(parsed_observations.keys()):
        epoch_data = parsed_observations[epoch]
 
        # Reputation snapshot used for this epoch's aggregation must be
        # taken BEFORE we decay alpha/beta -- otherwise newcomers and
        # under-observed honest nodes lose weight against Byzantines.
        prev_rep = alpha / (alpha + beta)
        epoch_info = [_default_epoch_node_info() for _ in range(N)]

        if not epoch_data:
            # No data this epoch: pure decay (mean is preserved, confidence
            # shrinks). Still apply caps/floors below.
            alpha = np.maximum(alpha, ALPHA_BETA_MIN)
            beta  = np.maximum(beta,  ALPHA_BETA_MIN)
            trust_epoch = alpha / (alpha + beta)
            for node in range(N):
                reputation_state_rows.append(
                    _reputation_state_row(
                        epoch, node, trust_epoch[node], alpha[node], beta[node],
                        prev_rep[node], epoch_info[node], False,
                    ))
            continue
 
        # NO-OP in this context.
        collapsed = collapse_observer_metric_lists(epoch_data)

        # Aggregate latency metrics across observers (trim-median, 2f+1 floor)
        # and normalize against the epoch's population baseline once per
        # target. Same score is injected into every observer's contribution.
        target_relative_scores = compute_per_target_relative_scores(epoch_data)

        for target in range(N):
            per_observer = []
            for observer in collapsed:
                if observer == target:
                    continue
                obs = collapsed[observer].get(target)
                if not obs:
                    continue
                s, w, eq = evidence_from_obs(
                    obs, target_relative_scores.get(target, {}))
                if s is None or w == 0:
                    continue
                per_observer.append((observer, s, w, eq))

            n_observers = len(per_observer)
            epoch_info[target]["n_observers"] = n_observers
            epoch_info[target]["regime"] = _aggregation_regime(n_observers)
 
            s_target, w_target, hard_equiv = aggregate_target_for_epoch(
                per_observer, prev_rep)
            epoch_info[target]["hard_equiv"] = hard_equiv
 
            if s_target is None:
                # No usable evidence on this target this epoch (it was out of
                # the committee, so no observer "expected" anything from it).
                # We must still age its Beta, but plain multiplicative decay
                # (alpha,beta *= LAMBDA_IDLE) interacts badly with the
                # ALPHA_BETA_MIN floor: once beta is pinned at the floor only
                # alpha keeps shrinking, so trust = alpha/(alpha+beta) slides
                # at a rate set by leftover alpha bookkeeping -- two equally
                # honest, equally unobserved nodes then decay at different
                # speeds for no behavioural reason.
                #
                # Instead, decompose Beta into mean = alpha/(alpha+beta) and
                # strength = alpha+beta, and treat "no observation" as:
                #   - drift the MEAN uniformly toward 0.5 (the no-information
                #     value) by LAMBDA_IDLE: unearned high reputation fades at
                #     a fixed, fair rate regardless of how much alpha was
                #     banked. The min() makes this one-directional -- it only
                #     pulls trust DOWN toward 0.5. A node already below 0.5
                #     (earned a bad reputation through real evidence) is pinned,
                #     so an attacker cannot launder its reputation back to
                #     neutral just by going silent.
                #   - shrink the STRENGTH by LAMBDA_IDLE: widen uncertainty so
                #     that if the node is observed again, fresh evidence can
                #     re-assert quickly instead of being drowned by stale
                #     banked counts.
                # LAMBDA_IDLE ~ 0.95 => ~13-epoch half-life for the gap to 0.5.
                if epoch == latest_epoch:
                    print(f"[INFO] Epoch {epoch}, target {target}: No usable evidence for reputation update; drift mean toward 0.5 and widen uncertainty.")
                mean = alpha[target] / (alpha[target] + beta[target])
                drifted = 0.5 + LAMBDA_IDLE * (mean - 0.5)
                mean = min(mean, drifted)
                strength = (alpha[target] + beta[target]) * LAMBDA_IDLE
                alpha[target] = mean * strength
                beta[target]  = (1.0 - mean) * strength
                continue

            epoch_info[target]["s_target"] = s_target
            epoch_info[target]["w_target"] = w_target
            epoch_info[target]["updated"] = True
 
            alpha[target] = LAMBDA_DECAY * alpha[target] + w_target * s_target
            beta[target] = LAMBDA_DECAY * beta[target] + w_target * (1.0 - s_target)
 
            if hard_equiv:
                beta[target] += BETA_HARD_PENALTY
 
        # Caps + floors
        total = alpha + beta
        over_cap = total > ALPHA_BETA_CAP
        cap_scaled = np.zeros(N, dtype=bool)
        if np.any(over_cap):
            indices = np.where(over_cap)[0]
            if epoch == latest_epoch:
                print(f"[WARN] Alpha + Beta for processes {indices.tolist()} went over {ALPHA_BETA_CAP} - {total[over_cap]}")
            scale = ALPHA_BETA_CAP / total[over_cap]
            cap_scaled[over_cap] = True
            alpha[over_cap] *= scale
            beta[over_cap]  *= scale
        alpha = np.maximum(alpha, ALPHA_BETA_MIN)
        beta  = np.maximum(beta,  ALPHA_BETA_MIN)
        trust_epoch = alpha / (alpha + beta)
        for node in range(N):
            reputation_state_rows.append(
                _reputation_state_row(
                    epoch, node, trust_epoch[node], alpha[node], beta[node],
                    prev_rep[node], epoch_info[node], bool(cap_scaled[node]),
                ))
 
    # After computing the alpha/beta for the past epochs within the sliding window,
    # compute the trust.
    trust = alpha / (alpha + beta)

    if LEARNING_DIR and reputation_state_rows:
        _write_reputation_state_csv(reputation_state_rows)

    # Save the trust to file.
    if LEARNING_DIR:
        epoch = sorted(parsed_observations.keys())[-1]
        trust_scores_path = os.path.join(LEARNING_DIR, "trust_scores.csv")
        write_header = not os.path.exists(trust_scores_path)
        with open(trust_scores_path, "a", newline="") as fh:
            w = csv.writer(fh)
            if write_header:
                w.writerow(["epoch"] + [f"node_{i}" for i in range(N)])
            w.writerow([epoch] + [f"{float(x):.3f}" for x in trust.tolist()])
    
    # print("---------------------------\n")
    # print(f"Epoch {epoch}: PRIMARY TRUST")
    # for i in range(N):
    #     print(f"    Process {i}: {trust[i]:.2f}")
    # print("\n---------------------------\n")

    return trust


def prepare_data_and_get_reputation(observations: list[tuple[int, str, str, str]]) -> np.ndarray:
    parsed_observations = parse_observations(observations)
    aggregated_observations = aggregate_observations(parsed_observations)

    trust = compute_reputation(parsed_observations)

    if SHOULD_SHADOW:
        compute_reputation_v2(aggregated_observations)

    return trust


def hash_seed(*parts) -> int:
    h = hashlib.sha256("|".join(str(p) for p in parts).encode()).digest()[:4]
    return int.from_bytes(h, "big")


NUMBER_OF_NEAR_GREEDY = 5


def committee_sample(reputation: np.ndarray, seed: int) -> list[list[int]]:
    """Efraimidis-Spirakis weighted random sampling without replacement.
    Each node i gets key k_i = u_i ** (1 / w_i); top-k by k_i are selected.
    Returns a binary mask of length n with exactly k ones.

    The returned list also begins with up to NUMBER_OF_NEAR_GREEDY
    "near-greedy" candidates that rotate among the multiple equally-optimal
    committees. The first is the deterministic top-Q-by-trust; the rest are
    random Q-subsets of the top-T nodes by trust, with T = Q + max(1, N // 10).
    Picking T just above Q means borderline-trust nodes rotate in and out
    while clearly low-trust nodes are excluded by construction.
    """
    Q = int(math.ceil((N + F + 1) / 2))
    committees = []
    weights = np.maximum(reputation, EPSILON_FLOOR)
    rng = np.random.default_rng(seed)
    for _ in range(NUMBER_OF_COMMITTEES):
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

    # Near-greedy candidates. Order nodes by trust (deterministic tiebreak
    # by index) and take the top-T as the pool to sample from.
    T = min(N, Q + max(1, N // 10))
    order = sorted(range(N), key=lambda i: (-float(weights[i]), i))
    top_T = order[:T]

    # First near-greedy: the deterministic top-Q. Always included.
    greedy_mask = [0] * N
    for i in order[:Q]:
        greedy_mask[i] = 1
    near_greedies = [greedy_mask]
    seen = {tuple(greedy_mask)}

    # Up to NUMBER_OF_NEAR_GREEDY - 1 more: random Q-subsets of top_T,
    # de-duplicated. Bounded retries because when T == Q only the greedy
    # exists and there is nothing else to draw.
    max_attempts = 4 * NUMBER_OF_NEAR_GREEDY
    attempts = 0
    while len(near_greedies) < NUMBER_OF_NEAR_GREEDY and attempts < max_attempts:
        attempts += 1
        chosen = rng.choice(top_T, size=Q, replace=False)
        mask = [0] * N
        for i in chosen:
            mask[int(i)] = 1
        key = tuple(mask)
        if key in seen:
            continue
        seen.add(key)
        near_greedies.append(mask)

    return near_greedies + committees


# def get_best_committee(reputation: np.ndarray, model: xgb.XGBRegressor, seed: int, epoch: int) -> list[int]:
#     """
#     Generate NUMBER_OF_COMMITTEES committees based on the processes' reputation.
#     Evaluate committees performance using the XGBoost model.
#     Print each committee followed by its predicted latency.
#     """
#     candidate_committees = committee_sample(reputation, hash_seed(seed, epoch))
#     X_candidates = np.array(candidate_committees, dtype=float)
#     predicted_latencies = model.predict(X_candidates)

#     # During experiments, we saw that XGBoost started predicted negative latencies (even though training data was positive)
#     # Solution - https://datascience.stackexchange.com/questions/82851/negative-values-in-xgboost-regression#:~:text=Would%20mapping%20positive,rather%20than%20numerically
#     predicted_latencies = np.exp(predicted_latencies) - 1

#     print(f"Generated {NUMBER_OF_COMMITTEES} committees: \n")
    
#     for committee, latency in zip(candidate_committees, predicted_latencies):
#         print(f"Committee: {committee} -> Predicted latency: {latency:.4f}")

#     print("\n---------------------------\n")

#     best_committee_idx = np.argmin(predicted_latencies)
#     best_committee = candidate_committees[best_committee_idx]
#     best_predicted_latency = predicted_latencies[best_committee_idx]
    
#     print(f"Selecting {best_committee} that yielded a predicted latency of {best_predicted_latency:.3f}")
#     print("\n---------------------------\n")
    
#     return best_committee

BETA_PRIOR_0 = 1.0
# Stochastic top-K selection over the acquisition values. Softmax over the
# top NUMBER_OF_TOP_CANDIDATES with a fixed temperature in acq units: when
# the best candidate is clearly best (large gap) probability concentrates
# on it; when several are near-tied, sampling becomes near-uniform.
NUMBER_OF_TOP_CANDIDATES = 5
SOFTMAX_TEMPERATURE = 0.1


def _proposed_committees_path(learning_dir: str, proposal_epoch: int) -> str:
    return os.path.join(learning_dir, f"proposed_committees_epoch_{proposal_epoch}.txt")


def write_proposed_committees_log(
    learning_dir: str,
    proposal_epoch: int,
    completed_epoch: int,
    seed: int,
    candidates: list[list[int]],
    log_pred: np.ndarray,
    prior_cost: np.ndarray,
    acq: np.ndarray,
    beta_t: float,
    t: int,
    drift_epoch: int | None,
    top_k_idx: list[int],
    probs: np.ndarray,
    chosen_idx: int,
) -> None:
    """Persist candidate committees and selection metrics for debugging."""
    pred_latency_ms = np.exp(log_pred) - 1
    path = _proposed_committees_path(learning_dir, proposal_epoch)
    tmp = path + ".tmp"
    lines: list[str] = [
        f"proposal_epoch={proposal_epoch}",
        f"completed_epoch={completed_epoch}",
        f"seed={seed}",
        f"t={t}",
        f"beta_t={beta_t:.6f}",
        f"drift_epoch={'' if drift_epoch is None else drift_epoch}",
        f"n_candidates={len(candidates)}",
        f"softmax_temperature={SOFTMAX_TEMPERATURE}",
        "",
        "candidates:",
    ]
    for i, committee in enumerate(candidates):
        lines.append(f"  [{i}]")
        lines.append(f"    committee_mask={committee}")
        lines.append(f"    nodes={format_committee(committee)}")
        lines.append(f"    log_pred={float(log_pred[i]):.6f}")
        lines.append(f"    predicted_latency_ms={float(pred_latency_ms[i]):.6f}")
        lines.append(f"    prior_cost={float(prior_cost[i]):.6f}")
        lines.append(f"    acq={float(acq[i]):.6f}")
        lines.append(f"    selected={int(i == chosen_idx)}")
        lines.append("")

    lines.extend([
        "top_k_distinct_by_acq:",
    ])
    for rank, cand_idx in enumerate(top_k_idx):
        lines.append(
            f"  rank={rank} candidate_idx={cand_idx} acq={float(acq[cand_idx]):.6f} "
            f"softmax_prob={float(probs[rank]):.6f}"
            f"{' SELECTED' if cand_idx == chosen_idx else ''}"
        )
    lines.append("")
    lines.append(f"chosen_candidate_idx={chosen_idx}")
    lines.append(f"chosen_committee_mask={candidates[chosen_idx]}")
    lines.append(f"chosen_nodes={format_committee(candidates[chosen_idx])}")
    lines.append(
        f"chosen_predicted_latency_ms={float(pred_latency_ms[chosen_idx]):.6f}"
    )

    with open(tmp, "w") as fh:
        fh.write("\n".join(lines))
        fh.write("\n")
    os.replace(tmp, path)


def get_best_committee(
    reputation,
    model,
    seed,
    epoch,
    learning_dir: str,
    drift_epoch: int | None = None,
):
    candidates = committee_sample(reputation, hash_seed(seed, epoch))
    X_candidates = np.array(candidates, dtype=float)

    # Was: predicted = np.exp(model.predict(X_candidates)) - 1
    # Now: stay in log space so we can add the prior penalty additively.
    log_pred = model.predict(X_candidates)             # log(latency + 1)

    # Prior cost per committee = sum of -log(trust_i) for i in committee.
    # High-trust committees ≈ 0; one Byzantine (trust≈0.03) adds ~3.5.
    trust = np.maximum(reputation, EPSILON_FLOOR)
    log_neg_trust = -np.log(trust)
    prior_cost = X_candidates @ log_neg_trust

    # Tempered prior–surrogate schedule. Inspired by the πBO decay (β_t =
    # β_0 / t) but here we additively blend point estimates rather than
    # wrap a Bayesian acquisition function. After drift we reset t to the
    # drift epoch so the prior dominates again — same role as during the
    # post-bootstrap phase before the surrogate is trustworthy.
    if drift_epoch is not None:
        t = max(1, epoch - drift_epoch + 1)
    else:
        t = max(1, epoch - BOOTSTRAPPING_THRESHOLD + 1)
    beta_t = BETA_PRIOR_0 / t

    acq = beta_t * prior_cost + (1 - beta_t) * log_pred

    print(epoch, drift_epoch, BOOTSTRAPPING_THRESHOLD)

    # Print each candidate with its acquisition value
    print(f"Generated {len(candidates)} committees and their acquisition values (acq). The value of t is {t}.\n")
    for i, (committee, acq_val, log_pred_val, prior_cost_val) in enumerate(zip(candidates, acq, log_pred, prior_cost)):
        print(f"Committee {i}: {committee} -> log_pred: {log_pred_val:.2f}, beta_t: {beta_t:.2f}, prior_cost: {prior_cost_val:.2f}, acq: {acq_val:.6f}")
    print("\n---------------------------\n")

    # Stochastic selection over the top-K *distinct* committees by
    # acquisition. The candidate pool can contain duplicates (the
    # near-greedies and weighted-random sampler can land on the same mask),
    # and we don't want a popular committee to consume multiple top-K slots
    # — that would silently bias selection toward it.
    sorted_idx = np.argsort(acq)
    top_k_idx: list[int] = []
    seen_masks: set[tuple[int, ...]] = set()
    for idx in sorted_idx:
        key = tuple(candidates[int(idx)])
        if key in seen_masks:
            continue
        seen_masks.add(key)
        top_k_idx.append(int(idx))
        if len(top_k_idx) == NUMBER_OF_TOP_CANDIDATES:
            break

    K = len(top_k_idx)
    top_k_acq = acq[top_k_idx]
    shifted = top_k_acq - top_k_acq.min()        # best gets 0, others >= 0
    weights_sm = np.exp(-shifted / SOFTMAX_TEMPERATURE)
    probs = weights_sm / weights_sm.sum()
    rng_sel = np.random.default_rng(hash_seed(seed, epoch, "select"))
    chosen_local = int(rng_sel.choice(K, p=probs))
    chosen_idx = top_k_idx[chosen_local]

    print(f"Top-{K} distinct committees by acquisition (softmax T={SOFTMAX_TEMPERATURE}):")
    for rank in range(K):
        cand = top_k_idx[rank]
        marker = " <- selected" if cand == chosen_idx else ""
        print(f"  rank {rank}: candidate {cand}, acq={acq[cand]:.4f}, prob={probs[rank]:.3f}{marker}")
    print("\n---------------------------\n")

    proposal_epoch = epoch + 1
    try:
        write_proposed_committees_log(
            learning_dir,
            proposal_epoch,
            epoch,
            seed,
            candidates,
            log_pred,
            prior_cost,
            acq,
            beta_t,
            t,
            drift_epoch,
            top_k_idx,
            probs,
            chosen_idx,
        )
    except OSError as e:
        print(
            f"[proposed-committees] could not write epoch {proposal_epoch} ({e})",
            file=sys.stderr,
        )

    return candidates[chosen_idx]


@dataclass
class DriftState:
    processed_epochs: set = field(default_factory=set)
    last_drift_epoch: int = -1
    last_drift_signal: str | None = None   # "latency"

    @classmethod
    def load(cls, learning_dir: str) -> "DriftState":
        candidates = [
            os.path.join(learning_dir, DRIFT_STATE_FILE),
            os.path.join(learning_dir, DRIFT_LEGACY_STATE_FILE),
        ]
        for path in candidates:
            if not os.path.exists(path):
                continue
            try:
                with open(path, "rb") as fh:
                    state = pickle.load(fh)
                if isinstance(state, cls):
                    return state
                if hasattr(state, "processed_epochs"):
                    return cls(
                        processed_epochs=set(state.processed_epochs),
                        last_drift_epoch=getattr(state, "last_drift_epoch", -1),
                        last_drift_signal=getattr(state, "last_drift_signal", None),
                    )
                raise TypeError(f"unexpected drift state type: {type(state)}")
            except Exception as e:
                print(f"[drift] could not load {path} ({e}); trying next",
                      file=sys.stderr)
        return cls()

    def save(self, path: str) -> None:
        tmp = path + ".tmp"
        with open(tmp, "wb") as fh:
            pickle.dump(self, fh)
        os.replace(tmp, path)   # atomic on POSIX


def detect_latency_drift_for_epoch(state: DriftState,
                                  learning_dir: str,
                                  all_observations: list,
                                  epoch_num: int,
                                  window_size: int) -> None:
    """Detect drift using avg relative error over recent epochs.

    This uses persisted predicted/actual committee latencies rather than
    recomputing only the last-epoch error.
    """
    if epoch_num < BOOTSTRAPPING_THRESHOLD:
        return

    # The training window shrinks after drift. Match that here so the
    # drift signal is computed over the same "reactive" horizon.
    if state.last_drift_epoch >= 0:
        elapsed = epoch_num - state.last_drift_epoch + 1
        effective_window = min(elapsed, window_size)
    else:
        effective_window = window_size

    path = _latency_log_path(learning_dir)
    rows = _read_latency_log(path)

    # Predictions only exist starting from the first epoch where the
    # pipeline uses XGBoost-based committee selection (i.e. after bootstrapping).
    # Therefore, exclude bootstrapping epochs from the averaging window.
    min_pred_epoch = BOOTSTRAPPING_THRESHOLD
    start_epoch = max(epoch_num - effective_window + 1, min_pred_epoch)
    used_epochs = []
    rel_errors: list[float] = []
    for e in range(start_epoch, epoch_num + 1):
        rec = rows.get(e)
        if not rec:
            continue
        pred = rec.get("predicted_ms")
        act = rec.get("actual_ms")
        if pred is None or act is None or act <= 0:
            continue
        rel_errors.append(abs(pred - act) / act)
        used_epochs.append(e)

    # Require we have a complete set for the epochs we intended to average.
    intended_window = epoch_num - start_epoch + 1
    if intended_window <= 0 or len(rel_errors) < intended_window:
        return

    avg_rel_err = float(np.mean(rel_errors))

    # Log which epochs were considered and their avg error.
    print(
        f"[drift-log] Considering epochs {used_epochs} -- avg_rel_error={avg_rel_err:.2%} (window={effective_window})"
    )

    if avg_rel_err > DRIFT_REL_ERROR_THRESHOLD:
        cooldown_ok = (
            state.last_drift_epoch < 0
            or epoch_num - state.last_drift_epoch >= DRIFT_COOLDOWN_EPOCHS
        )
        if cooldown_ok:
            state.last_drift_epoch = epoch_num
            state.last_drift_signal = "latency"
            print(
                f"\n[drift] XGB latency drift @ epoch {epoch_num} "
                f"(avg_rel_err={avg_rel_err:.1%}, window={effective_window})\n"
            )


def update_drift_detector(state: DriftState,
                          learning_dir: str,
                          all_observations: list,
                          new_observations: list,
                          window_size: int) -> None:
    """Check every not-yet-processed epoch for XGBoost latency drift."""
    for epoch_num, _, _, _ in sorted(new_observations, key=lambda t: t[0]):
        if epoch_num in state.processed_epochs:
            continue
        detect_latency_drift_for_epoch(
            state, learning_dir, all_observations, epoch_num, window_size)
        state.processed_epochs.add(epoch_num)


def run_pipeline(learning_dir: str, window_size: int, seed: int, drift_detection: bool) -> list[int]:
    rng = np.random.default_rng(seed=seed)
    observations = get_epoch_files(learning_dir)
    if not observations:
        raise ValueError(f"no observations found in {learning_dir}")

    current_epoch = observations[-1][0]

    # Persist actual latency for the epoch that just completed (current_epoch).
    # The prediction for this epoch was written when it was selected previously.
    try_record_actual_latency_for_epoch(learning_dir, observations, current_epoch)

    # 0. XGBoost latency drift detection (uses full history, not reactive window).
    effective_window = window_size
    if drift_detection:
        drift_state_path = os.path.join(learning_dir, DRIFT_STATE_FILE)
        drift_state      = DriftState.load(learning_dir)

        new_obs = [o for o in observations if o[0] not in drift_state.processed_epochs]
        if new_obs:
            update_drift_detector(
                drift_state, learning_dir, observations, new_obs, window_size)

        drift_state.save(drift_state_path)

        if drift_state.last_drift_epoch >= 0:
            elapsed = current_epoch - drift_state.last_drift_epoch + 1
            effective_window = min(elapsed, window_size)

    # Window for training/reputation. Drift detector has already seen full history.
    xgboost_observations = observations[-effective_window:]

    # 1. Prepare training data (latency) and train XGBoost.
    model = prepare_data_and_train_xgboost(xgboost_observations)

    # 2. Prepare local observations and execute the reputation system.
    # The obsevations contain the entire history, not only the last window.
    reputation = prepare_data_and_get_reputation(observations)

    # 3. Compute reputation. If we are still in bootstrapping period,
    # generate committee at ranom. Otherwise, generate based on the computed trust.
    n_epochs = len(observations)
    if current_epoch < BOOTSTRAPPING_THRESHOLD - 1:
        print(f"Bootstrapping period. Current epoch {current_epoch} < {BOOTSTRAPPING_THRESHOLD} (BOOTSTRAPPING_THRESHOLD).")
        return generate_bootstrap_committee(n_epochs, rng)

    drift_epoch_for_pibo = None
    if drift_detection and drift_state.last_drift_epoch >= 0:
        drift_epoch_for_pibo = drift_state.last_drift_epoch

    # 4. Get best committee for the next epoch
    next_committee = get_best_committee(
        reputation,
        model,
        seed,
        current_epoch,
        learning_dir,
        drift_epoch=drift_epoch_for_pibo,
    )

    # Persist the prediction for the *next* epoch, so drift detection can
    # compare it to actual latency once that epoch completes.
    next_epoch = current_epoch + 1
    try:
        predicted_next = predict_latency_ms(model, next_committee)
        upsert_predicted_latency_ms(learning_dir, next_epoch, predicted_next)
    except Exception as e:
        print(f"[latency-log] could not record predicted latency ({e})", file=sys.stderr)

    return next_committee


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--learning_dir", required=True, help="directory with latency_*.csv and config_*.csv")
    parser.add_argument("--window_size", type=int, default=10)
    parser.add_argument("--n", type=int, default=5)
    parser.add_argument("--f", type=int, default=1)
    parser.add_argument("--seed", type=int, default=42, help="seed for the numpy RNG")
    parser.add_argument("--drift_detection", type=_parse_bool, default=False)
    args = parser.parse_args(argv)
    
    print(f"Running with Drift Detection - {args.drift_detection}")

    global N, F, Q, LEARNING_DIR
    N = args.n
    F = args.f
    Q = int(np.ceil((N + F + 1) / 2))
    assert N >= 3 * F + 1, "N needs to be at least 3f+1. Failing."
    LEARNING_DIR = args.learning_dir

    committee = run_pipeline(args.learning_dir, args.window_size, args.seed, args.drift_detection)
    print(f"Suggested committee: {format_committee(committee)}")
    return 0

if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))