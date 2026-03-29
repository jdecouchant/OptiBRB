#!/usr/bin/env python3
"""
Observation-Based Anomaly Detection & UCB Committee Selection for OptiBRB.

Workflow:
  1. Run BRB epochs with current configuration
  2. Paste observation CSVs, latency CSVs, and committee vectors into EPOCHS below
  3. Run this script -> get anomaly scores + new committee assignments
  4. Use new committees in next epoch
  5. Repeat

Feeds raw (observer, target) pairs directly to Isolation Forest — no
aggregation — so the model can learn which observers report differently
from the majority (Byzantine observers lying) and which targets are
flagged by reliable observers (Byzantine targets misbehaving).
"""

import csv
import io
import json
import math
import os
from collections import defaultdict

import numpy as np
from sklearn.ensemble import IsolationForest

# ============================================================
# PROTOCOL PARAMETERS
# ============================================================
N = 7
f = 1
Q = (N + f + 1 + 1) // 2  # ceil((N+f+1)/2) = 5

COMMITTEE_SIZES = {
    "S_send":   Q,
    "S_echo":   f + 1,
    "S_q_echo": 2 * f + 1,
}

# Sliding window size (number of past epochs to use for Isolation Forest).
W = 5

# UCB exploration constant.
C_EXPLORE = 1.0

# Exponential decay factor for older epochs in the training matrix.
DECAY_FACTOR = 0.9

# Asymmetric EMA parameters: fast penalty, slow recovery.
ALPHA_DOWN = 0.7
ALPHA_UP = 0.2

# Weight for combining observer reliability and target suspicion.
TRUST_ALPHA = 0.5

# Latency suspicion penalty weight.
LATENCY_PENALTY = 0.1

# Minimum UCB score (prevents permanent exclusion).
FLOOR = 0.05

# Feature columns used for IF (excludes instances_observed which is metadata).
FEATURE_COLS = [
    "send_silence_rate",
    "echo_silence_rate",
    "ready_silence_rate",
    "equivocation_count",
    "recovery_correlation",
]

# ============================================================
# EPOCH DATA — loaded from epochs.json
# ============================================================
_EPOCHS_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "epochs.json")

_DEFAULT_EPOCHS = [
    
    # ----- PASTE NEXT EPOCH HERE -----
]


# ============================================================
# PARSING
# ============================================================

def parse_observations(csv_text: str) -> list[dict]:
    """Parse observation CSV into list of dicts with typed fields."""
    reader = csv.DictReader(io.StringIO(csv_text.strip()))
    entries = []
    for row in reader:
        entries.append({
            "process": row["process"],
            "target": row["target"],
            "send_silence_rate": float(row["send_silence_rate"]),
            "echo_silence_rate": float(row["echo_silence_rate"]),
            "ready_silence_rate": float(row["ready_silence_rate"]),
            "equivocation_count": int(row["equivocation_count"]),
            "instances_observed": int(row["instances_observed"]),
            "recovery_correlation": float(row["recovery_correlation"]),
        })
    return entries


def parse_latencies(csv_text: str) -> dict[str, dict[str, float]]:
    """Parse latency CSV into {broadcast_id: {process: latency_ms}}."""
    reader = csv.DictReader(io.StringIO(csv_text.strip()))
    broadcasts: dict[str, dict[str, float]] = defaultdict(dict)
    for row in reader:
        broadcasts[row["broadcast_id"]][row["process"]] = float(row["latency_ms"])
    return dict(broadcasts)


# ============================================================
# RAW FEATURE MATRIX (NO AGGREGATION)
# ============================================================

def build_raw_feature_matrix(
    observations: list[dict],
) -> tuple[np.ndarray, list[tuple[str, str]]]:
    """
    Build feature matrix directly from raw (observer, target) pairs.
    No aggregation — each row preserves observer identity.

    Returns:
        X: array of shape (n_pairs, n_features)
        labels: list of (observer, target) for each row
    """
    rows = []
    labels = []
    for obs in observations:
        rows.append([obs[col] for col in FEATURE_COLS])
        labels.append((obs["process"], obs["target"]))
    return np.array(rows, dtype=float), labels


def build_training_matrix(
    epoch_matrices: list[tuple[np.ndarray, list[tuple[str, str]]]],
) -> tuple[np.ndarray, list[tuple[str, str, int, float]]]:
    """
    Stack raw feature matrices from sliding window of epochs.
    Applies exponential decay weighting for older epochs.

    Returns:
        X: array of shape (total_pairs, n_features)
        labels: list of (observer, target, epoch_idx, weight) per row
    """
    all_rows = []
    all_labels = []
    n = len(epoch_matrices)
    for epoch_idx, (X_epoch, labels_epoch) in enumerate(epoch_matrices):
        weight = DECAY_FACTOR ** (n - 1 - epoch_idx)
        all_rows.append(X_epoch)
        for obs, tgt in labels_epoch:
            all_labels.append((obs, tgt, epoch_idx, weight))
    return np.vstack(all_rows), all_labels


# ============================================================
# ISOLATION FOREST ON RAW PAIRS
# ============================================================

def compute_pair_anomaly_scores(
    X: np.ndarray,
    labels: list[tuple[str, str, int, float]],
    latest_epoch_idx: int,
) -> tuple[dict[tuple[str, str], float], np.ndarray]:
    """
    Train Isolation Forest on the full raw matrix and extract per-pair
    anomaly scores for the latest epoch.

    Returns:
        pair_scores: {(observer, target): score} for latest epoch, in [0,1]
                     where 0 = most anomalous, 1 = most normal
        all_raw_scores: raw IF scores for all rows
    """
    contamination = max(f / N, 0.01)
    model = IsolationForest(
        n_estimators=200,
        contamination=contamination,
        random_state=42,
    )

    # Apply sample weights for decay
    sample_weights = np.array([w for _, _, _, w in labels])
    model.fit(X, sample_weight=sample_weights)

    raw_scores = model.score_samples(X)

    # Min-max normalize
    score_min = raw_scores.min()
    score_max = raw_scores.max()
    if score_max - score_min < 1e-12:
        normalized = np.full_like(raw_scores, 0.5)
    else:
        normalized = (raw_scores - score_min) / (score_max - score_min)

    # Extract latest epoch scores
    pair_scores = {}
    for i, (obs, tgt, epoch_idx, _w) in enumerate(labels):
        if epoch_idx == latest_epoch_idx:
            pair_scores[(obs, tgt)] = float(normalized[i])

    return pair_scores, raw_scores


def derive_node_scores(
    pair_scores: dict[tuple[str, str], float],
    all_ids: list[str],
) -> tuple[dict[str, float], dict[str, float]]:
    """
    Derive per-node observer reliability and target suspicion from
    per-pair IF anomaly scores.

    Observer reliability: mean IF score across all targets this observer
    reported on. Low score = observer's reports are anomalous = unreliable.

    Target suspicion: weighted mean of (1 - IF score) across all observers
    who reported on this target, weighted by observer reliability.
    High suspicion = target flagged by reliable observers.

    Returns:
        observer_reliability: {node: score in [0,1]}, 1 = reliable
        target_suspicion: {node: score in [0,1]}, 1 = suspicious
    """
    # Observer reliability: how normal are this observer's reports?
    observer_scores: dict[str, list[float]] = defaultdict(list)
    for (obs, _tgt), score in pair_scores.items():
        observer_scores[obs].append(score)

    observer_reliability = {}
    for node in all_ids:
        scores = observer_scores.get(node, [])
        observer_reliability[node] = float(np.mean(scores)) if scores else 0.5

    # Target suspicion: are reliable observers flagging this target?
    target_flags: dict[str, list[tuple[float, float]]] = defaultdict(list)
    for (obs, tgt), score in pair_scores.items():
        # (1 - score) = anomaly signal, weighted by observer reliability
        target_flags[tgt].append((1.0 - score, observer_reliability[obs]))

    target_suspicion = {}
    for node in all_ids:
        flags = target_flags.get(node, [])
        if flags:
            signals, weights = zip(*flags)
            w_sum = sum(weights)
            if w_sum > 0:
                target_suspicion[node] = sum(s * w for s, w in zip(signals, weights)) / w_sum
            else:
                target_suspicion[node] = float(np.mean(signals))
        else:
            target_suspicion[node] = 0.0

    return observer_reliability, target_suspicion


# ============================================================
# LATENCY SUSPICION (MAD-based outlier detection)
# ============================================================

def compute_latency_suspicion(
    latencies_csv: str,
) -> dict[str, float]:
    """
    Compute per-target latency suspicion using MAD-based z-scores.
    Only considers nodes that actually broadcast (have latency data).
    Returns suspicion in [0, 1] where 1 = highly anomalous latency.
    """
    latencies = parse_latencies(latencies_csv)

    # Aggregate: per broadcast, take median across observer reports
    per_broadcast_median: dict[str, float] = {}
    for bid, reports in latencies.items():
        per_broadcast_median[bid] = float(np.median(list(reports.values())))

    # Group by broadcaster (target)
    per_target: dict[str, list[float]] = defaultdict(list)
    for bid, med_lat in per_broadcast_median.items():
        broadcaster = bid.split(":")[0]  # "node-X"
        per_target[broadcaster].append(med_lat)

    # Per-target median latency
    target_median_lat = {
        tgt: float(np.median(lats)) for tgt, lats in per_target.items()
    }

    if len(target_median_lat) < 2:
        return {tgt: 0.0 for tgt in target_median_lat}

    # MAD-based z-score
    values = np.array(list(target_median_lat.values()))
    median_val = np.median(values)
    mad = np.median(np.abs(values - median_val))
    if mad < 1e-9:
        return {tgt: 0.0 for tgt in target_median_lat}

    suspicion = {}
    for tgt, lat in target_median_lat.items():
        z = abs(lat - median_val) / (mad * 1.4826)  # 1.4826 = consistency constant
        # Sigmoid-like mapping: z > 3 → suspicion ~ 1
        suspicion[tgt] = min(1.0, z / 3.0)

    return suspicion


# ============================================================
# TRUST EMA (Asymmetric: fast penalty, slow recovery)
# ============================================================

class TrustEMA:
    def __init__(self, all_ids: list[str]):
        self.trust = {pid: 0.5 for pid in all_ids}

    def update(self, epoch_trust: dict[str, float]):
        for pid, new_val in epoch_trust.items():
            current = self.trust[pid]
            if new_val < current:
                alpha = ALPHA_DOWN
            else:
                alpha = ALPHA_UP
            self.trust[pid] = current + alpha * (new_val - current)

    def get_scores(self) -> dict[str, float]:
        return dict(self.trust)


# ============================================================
# UCB COMMITTEE SELECTION
# ============================================================

def select_committee(
    process_scores: dict[str, float],
    observation_density: dict[str, float],
    epoch_number: int,
    committee_size: int,
    c: float = C_EXPLORE,
    floor: float = FLOOR,
) -> list[str]:
    ucb_scores = {}
    for proc_id, mu in process_scores.items():
        n_eff = observation_density.get(proc_id, 1.0)
        exploration = c * math.sqrt(math.log(epoch_number + 1) / max(n_eff, 1.0))
        ucb_scores[proc_id] = max(mu + exploration, floor)
    ranked = sorted(ucb_scores.items(), key=lambda x: x[1], reverse=True)
    return [proc_id for proc_id, _score in ranked[:committee_size]]


def select_all_committees(
    process_scores: dict[str, float],
    observation_density: dict[str, float],
    epoch_number: int,
) -> dict:
    committees = {}
    for name, size in COMMITTEE_SIZES.items():
        committees[name] = select_committee(
            process_scores, observation_density, epoch_number, size,
        )

    in_any = set()
    for members in committees.values():
        in_any.update(members)

    committee_vector = [
        1 if f"node-{i}" in in_any else 0
        for i in range(N)
    ]

    return {
        "committees": committees,
        "committee_vector": committee_vector,
    }


# ============================================================
# MAIN
# ============================================================

def run_optimizer():
    n_epochs = len(EPOCHS)
    all_ids = [f"node-{i}" for i in range(N)]

    print("=" * 60)
    print(f"  Observation-Based Anomaly Detector — Epoch {n_epochs}")
    print("=" * 60)
    print(f"  N={N}, f={f}, Q={Q}, W={W}")
    print(f"  Committee sizes: {COMMITTEE_SIZES}")
    print()

    # ------------------------------------------------------------------
    # Step 1: Build raw feature matrices per epoch (no aggregation)
    # ------------------------------------------------------------------
    print("--- Step 1: Raw Feature Matrices (no aggregation) ---")
    epoch_matrices = []
    epoch_observations = []

    for i, epoch in enumerate(EPOCHS):
        observations = parse_observations(epoch["observations_csv"])
        epoch_observations.append(observations)
        X, labels = build_raw_feature_matrix(observations)
        epoch_matrices.append((X, labels))
        print(f"  Epoch {i+1}: {len(labels)} (observer, target) pairs, "
              f"{X.shape[1]} features each")
    print()

    # Use sliding window
    window = epoch_matrices[-W:]
    window_start = max(0, n_epochs - W)

    # ------------------------------------------------------------------
    # Step 2: Isolation Forest on raw pairs
    # ------------------------------------------------------------------
    print("--- Step 2: Isolation Forest on Raw (Observer, Target) Pairs ---")
    X_all, labels_all = build_training_matrix(window)
    latest_epoch_idx = len(window) - 1

    total_pairs = X_all.shape[0]
    print(f"  Training on {len(window)} epoch(s), {total_pairs} raw pairs")

    pair_scores, _ = compute_pair_anomaly_scores(X_all, labels_all, latest_epoch_idx)
    observer_reliability, target_suspicion = derive_node_scores(pair_scores, all_ids)

    print(f"\n  {'Observer':<10} {'Reliability':>12}   {'As Target':>12} {'Suspicion':>10}")
    print(f"  {'-'*10} {'-'*12}   {'-'*12} {'-'*10}")
    for node in all_ids:
        rel = observer_reliability[node]
        sus = target_suspicion[node]
        marker = ""
        if rel < 0.4:
            marker += " <- unreliable observer"
        if sus > 0.6:
            marker += " <- suspicious target"
        print(f"  {node:<10} {rel:>12.4f}   {node:<12} {sus:>10.4f}{marker}")
    print()

    # ------------------------------------------------------------------
    # Step 3: Combine into epoch trust + latency adjustment
    # ------------------------------------------------------------------
    print("--- Step 3: Combined Trust Scores ---")

    # Compute latency suspicion from latest epoch
    latest_latencies = EPOCHS[-1].get("latencies_csv", "")
    lat_suspicion = compute_latency_suspicion(latest_latencies) if latest_latencies else {}

    epoch_trust = {}
    for node in all_ids:
        rel = observer_reliability[node]
        sus = target_suspicion[node]
        trust = TRUST_ALPHA * rel + (1 - TRUST_ALPHA) * (1.0 - sus)
        # Apply latency penalty (only for nodes that broadcast)
        if node in lat_suspicion:
            trust = max(0.0, trust - LATENCY_PENALTY * lat_suspicion[node])
        epoch_trust[node] = trust

    print(f"  {'Node':<10} {'Obs Rel':>8} {'Tgt Sus':>8} {'Lat Sus':>8} {'Trust':>8}")
    for node in all_ids:
        lat_s = lat_suspicion.get(node, 0.0)
        print(f"  {node:<10} {observer_reliability[node]:>8.4f} "
              f"{target_suspicion[node]:>8.4f} {lat_s:>8.4f} "
              f"{epoch_trust[node]:>8.4f}")
    print()

    # ------------------------------------------------------------------
    # Step 4: EMA trust (replay all epochs)
    # ------------------------------------------------------------------
    print("--- Step 4: Trust EMA (Asymmetric) ---")
    trust_ema = TrustEMA(all_ids)

    # For multi-epoch: replay each epoch through EMA
    for ep_idx in range(len(window)):
        if len(window) > 1:
            prefix = window[:ep_idx + 1]
            X_prefix, labels_prefix = build_training_matrix(prefix)
            ps, _ = compute_pair_anomaly_scores(X_prefix, labels_prefix, ep_idx)
            obs_rel, tgt_sus = derive_node_scores(ps, all_ids)
        else:
            obs_rel = observer_reliability
            tgt_sus = target_suspicion

        ep_trust = {}
        for node in all_ids:
            ep_trust[node] = TRUST_ALPHA * obs_rel[node] + (1 - TRUST_ALPHA) * (1.0 - tgt_sus[node])
        trust_ema.update(ep_trust)

    # Apply latency penalty to final EMA
    final_trust = trust_ema.get_scores()
    for node in all_ids:
        if node in lat_suspicion:
            final_trust[node] = max(0.0, final_trust[node] - LATENCY_PENALTY * lat_suspicion[node])

    print(f"  {'Node':<10} {'EMA Trust':>10}")
    for node in all_ids:
        marker = "  <- suspicious" if final_trust[node] < 0.3 else ""
        print(f"  {node:<10} {final_trust[node]:>10.4f}{marker}")
    print()

    # ------------------------------------------------------------------
    # Step 5: UCB committee selection
    # ------------------------------------------------------------------
    print("--- Step 5: UCB Committee Selection ---")

    # Observation density from latest epoch
    obs_density = defaultdict(float)
    for obs_entry in epoch_observations[-1]:
        obs_density[obs_entry["target"]] += obs_entry["instances_observed"]
    # Normalize by number of observers
    for tgt in obs_density:
        n_observers = sum(1 for o in epoch_observations[-1] if o["target"] == tgt)
        if n_observers > 0:
            obs_density[tgt] /= n_observers

    result = select_all_committees(final_trust, dict(obs_density), n_epochs)

    for name, members in result["committees"].items():
        member_str = ", ".join(sorted(members))
        print(f"  {name:<10}: [{member_str}]")

    print()
    print(f"  Committee vector (paste into next epoch):")
    print(f"    {result['committee_vector']}")
    print()

    # ------------------------------------------------------------------
    # Suspicion summary
    # ------------------------------------------------------------------
    print("--- Suspicion Summary ---")
    suspicious = sorted(
        [(pid, final_trust[pid]) for pid in all_ids if final_trust[pid] < 0.3],
        key=lambda x: x[1],
    )
    if suspicious:
        for pid, score in suspicious:
            rel = observer_reliability[pid]
            sus = target_suspicion[pid]
            lat_s = lat_suspicion.get(pid, 0.0)
            print(f"  !! {pid}: trust={score:.4f}, "
                  f"obs_reliability={rel:.4f}, "
                  f"target_suspicion={sus:.4f}, "
                  f"latency_suspicion={lat_s:.4f}")
    else:
        print("  No processes flagged as suspicious (trust < 0.3).")
        if n_epochs < 2:
            print("  Note: more epochs will improve detection accuracy.")

    print()
    print("=" * 60)
    print("  NEXT STEP: Use the committee vector above for your next")
    print("  epoch, then paste the new data into EPOCHS and rerun.")
    print("=" * 60)


if __name__ == "__main__":
    run_optimizer()
