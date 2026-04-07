"""
Adaptive committee selection for OptiBRB.

Implements Parts 3-5 of the adaptive-committee pipeline:
  Part 3 — Robust aggregation of per-epoch observation reports.
  Part 4 — Three-stage scoring (Mahalanobis/MCD anomaly → asymmetric-EMA trust
           → UCB weighting).
  Part 5 — Deterministic top-Q committee selection.

Input layout (written by test/learn/main.go):
  <learning_dir>/epoch_<N>.csv    observations (long form, one row per
                                  observer/target) copied from the C++ run.
  <learning_dir>/config_<N>.csv   node,in_committee pairs for epoch N.

Persistent state lives next to the data in:
  <learning_dir>/adaptive_committee_state.json

CLI contract (drop-in compatible with the Go harness's parseAnomalyOutput):
  python adaptive_committee.py <learning_dir> [window_size]

Stdout ends with a pandas table whose columns include at minimum
  node, anomaly_score, is_anomaly, suggested_committee
so that test/learn/main.go can parse it unchanged.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import sys
from collections import deque
from typing import Iterable

import numpy as np
import pandas as pd
from scipy.stats import chi2
from sklearn.covariance import LedoitWolf
from sklearn.ensemble import IsolationForest


# ── Configuration ────────────────────────────────────────────────────────────

DEFAULT_WINDOW_SIZE = 10
DEFAULT_UCB_C = 0.3
FLOOR_WEIGHT = 0.05
FAST_ALPHA = 0.4    # penalty: suspicion rises over 2-3 epochs, not 1
SLOW_ALPHA = 0.2    # recovery: suspicion decays slowly
ANOMALY_IS_ANOMALY_THRESHOLD = 0.5  # suspicion > 0.5 → flagged
SUSPICION_GATE = 0.7  # nodes with suspicion > this are ineligible for committee (Fix 2)
BOOTSTRAP_EPOCHS = 3  # Fix A: skip anomaly scoring until window has this many rows.
DEFAULT_EXPLORATION_EPOCHS = 10  # diverse pre-computed committees before trust-based selection
DEFAULT_EXPLORATION_SEED = 42    # deterministic seed for reproducible exploration schedule
EXPLORATION_NOISE = 0.3          # noise scale for deficit-guided random exclusion

# Features emitted by OptiBRB::print_epoch_observations (src/protocols/OptiBRB.cpp).
BINARY_FEATURES = ["equivocation_count"]
RATE_FEATURES = ["q_echo_silence_rate", "ready_silence_rate", "recovery_rate"]
CONTINUOUS_FEATURES = ["avg_q_echo_latency_ms", "avg_ready_latency_ms"]
ALL_FEATURES = BINARY_FEATURES + RATE_FEATURES + CONTINUOUS_FEATURES

STATE_FILENAME = "adaptive_committee_state.json"


# ── Part 3: Robust Aggregation ───────────────────────────────────────────────

def supermajority_vote(flags: np.ndarray, f: int) -> float:
    """
    Binary supermajority: return 1.0 iff at least 2f+1 reporters report >0.
    NaN if fewer than 2f+1 valid (non-NaN) reports exist.

    Why 2f+1: a Byzantine coalition of size f cannot frame an honest node on
    its own because they need f+1 honest corroborators to cross the threshold.
    """
    valid = flags[~np.isnan(flags)]
    if len(valid) < 2 * f + 1:
        return float("nan")
    positives = int(np.sum(valid > 0))
    return 1.0 if positives >= 2 * f + 1 else 0.0


def trimmed_stat(values: np.ndarray, f: int, stat: str) -> float:
    """
    Coordinate-wise trimmed median or mean. Drops f lowest and f highest
    non-NaN values, then aggregates the remainder.

    Fallbacks:
      - If k < 2f+1 valid reports, trimming would erase everything, so we
        fall back to the plain median/mean over the valid values.
      - If k == 0, return NaN.
    """
    assert stat in ("median", "mean")
    valid = values[~np.isnan(values)]
    k = len(valid)
    if k == 0:
        return float("nan")

    if k < 2 * f + 1:
        return float(np.median(valid) if stat == "median" else np.mean(valid))

    sorted_vals = np.sort(valid)
    trimmed = sorted_vals[f:k - f]
    if len(trimmed) == 0:
        # Defensive — shouldn't happen given the k check, but avoid NaN on edge.
        return float(np.median(valid) if stat == "median" else np.mean(valid))
    return float(np.median(trimmed) if stat == "median" else np.mean(trimmed))


def aggregate_epoch(
    obs_df: pd.DataFrame,
    all_nodes: list[str],
    f: int,
) -> pd.DataFrame:
    """
    Reduce N observation reports per target to one canonical feature vector.
    Returns a DataFrame indexed by node with one row per node in `all_nodes`
    (missing targets get a NaN row so the sliding window stays rectangular).
    """
    rows: list[dict] = []
    for target in all_nodes:
        target_rows = obs_df[obs_df["target"] == target]
        row: dict = {"node": target}

        for feat in BINARY_FEATURES:
            vals = target_rows[feat].to_numpy(dtype=float) if not target_rows.empty else np.array([])
            row[feat] = supermajority_vote(vals, f)

        for feat in RATE_FEATURES:
            vals = target_rows[feat].to_numpy(dtype=float) if not target_rows.empty else np.array([])
            row[feat] = trimmed_stat(vals, f, stat="median")

        for feat in CONTINUOUS_FEATURES:
            vals = target_rows[feat].to_numpy(dtype=float) if not target_rows.empty else np.array([])
            row[feat] = trimmed_stat(vals, f, stat="mean")

        rows.append(row)

    return pd.DataFrame(rows).set_index("node")


# ── Part 4 Stage 1: Anomaly scoring ──────────────────────────────────────────

def _robust_standardize(
    window_matrix: np.ndarray,
    current_matrix: np.ndarray,
) -> tuple[np.ndarray, np.ndarray]:
    """
    Per-column median/MAD standardization (Fix 2).

    Computes the column median and median-absolute-deviation from the window,
    then applies `(x − median) / (1.4826 * MAD)` to both window and current
    rows. This puts every feature on the same scale — otherwise the binary
    equivocation flag (0/1) is drowned out by the latency features (1000s of
    ms) in the downstream Mahalanobis distance. Constant columns (MAD ≈ 0)
    fall back to a unit scale so we don't divide by zero.

    NaNs in the output are left as NaN; callers impute them to 0 (the median
    in standardized coordinates) after deciding which rows to score.
    """
    col_median = np.nanmedian(window_matrix, axis=0)
    col_median = np.where(np.isnan(col_median), 0.0, col_median)

    abs_dev = np.abs(window_matrix - col_median)
    col_mad = np.nanmedian(abs_dev, axis=0) * 1.4826
    col_mad = np.where(np.isnan(col_mad) | (col_mad < 1e-9), 1.0, col_mad)

    return (window_matrix - col_median) / col_mad, (current_matrix - col_median) / col_mad


def score_anomalies_mahalanobis(
    window_stack: np.ndarray,
    current: np.ndarray,
    n: int,
    f: int,
) -> np.ndarray:
    """
    Fit a Ledoit-Wolf shrinkage estimator on the window and score each current
    row via the χ² CDF of its Mahalanobis distance. Returns anomaly scores in
    [0, 1] (higher = more anomalous).

    Why Ledoit-Wolf instead of MCD (Fix C):
      MCD on tiny rank-deficient windows produces essentially random extreme
      scores — the covariance ends up near-singular, distances blow up, and
      chi2.cdf saturates to ~1.0 for arbitrary nodes. Ledoit-Wolf shrinks
      toward a diagonal prior, stays well-conditioned even with only a few
      rows, and produces meaningful scores from the first real epoch.
    """
    d = window_stack.shape[1]

    try:
        lw = LedoitWolf(store_precision=True).fit(window_stack)
        mu = lw.location_
        inv_cov = lw.precision_
    except (ValueError, np.linalg.LinAlgError):
        mu = np.mean(window_stack, axis=0)
        cov = np.cov(window_stack, rowvar=False)
        if cov.ndim == 0:
            cov = np.array([[float(cov)]])
        cov = cov + 1e-6 * np.eye(d)
        inv_cov = np.linalg.inv(cov)

    diffs = current - mu
    d2 = np.einsum("ij,jk,ik->i", diffs, inv_cov, diffs)
    d2 = np.clip(d2, 0.0, None)
    return chi2.cdf(d2, df=d)


def score_anomalies_iforest(
    window_stack: np.ndarray,
    current: np.ndarray,
    n: int,
    f: int,
) -> np.ndarray:
    """Isolation Forest ablation scorer, kept for comparison with learning_if.py."""
    contamination = max(min(f / n, 0.5), 1e-4)
    iforest = IsolationForest(
        n_estimators=100,
        contamination=contamination,
        random_state=0,
    )
    iforest.fit(window_stack)
    # decision_function: higher = more normal. Flip and min-max normalize.
    raw = -iforest.decision_function(current)
    rmin, rmax = float(np.min(raw)), float(np.max(raw))
    if math.isclose(rmax, rmin):
        return np.full_like(raw, 0.5, dtype=float)
    return (raw - rmin) / (rmax - rmin)


def score_anomalies(
    window: list[pd.DataFrame],
    current_df: pd.DataFrame,
    n: int,
    f: int,
    scorer: str = "mahalanobis",
    suspicion: dict[str, float] | None = None,
) -> pd.Series:
    """
    window: aggregated epoch frames (including current_df as the last element).
    Returns a Series of anomaly scores indexed by node id.

    If `suspicion` is provided, nodes with suspicion > SUSPICION_GATE are
    excluded from the Ledoit-Wolf fitting set so that Byzantine behavior
    cannot poison the "normal" baseline.
    """
    nodes = list(current_df.index)

    # Fix A: bootstrap phase. With fewer than BOOTSTRAP_EPOCHS rows the window
    # cannot support a meaningful covariance estimate — even Ledoit-Wolf needs
    # a handful of samples to produce non-trivial shrinkage targets. Return NaN
    # for everyone so update_trust skips the epoch entirely; suspicion stays at
    # its initial value (0) and the harness keeps using its seed committee
    # until we have enough observations to judge anyone.
    if len(window) < BOOTSTRAP_EPOCHS:
        return pd.Series(
            np.full(len(nodes), np.nan, dtype=float),
            index=nodes,
            name="anomaly",
        )

    window_matrix = np.vstack(
        [frame.reindex(nodes)[ALL_FEATURES].to_numpy(dtype=float) for frame in window]
    )
    current_matrix = current_df.reindex(nodes)[ALL_FEATURES].to_numpy(dtype=float)

    # Fix 1: freeze unobserved nodes. A node that was out of the committee this
    # epoch produces no Q-ECHO / READY traffic, so its entire feature row is NaN.
    # Imputing it to the window's column median would make a benched Byzantine
    # look "normal", and the slow-α EMA + UCB exploration bonus would drag it
    # back in next epoch. Instead we emit NaN for those nodes so update_trust
    # skips them and their suspicion carries forward unchanged.
    observed_mask = ~np.isnan(current_matrix).all(axis=1)

    # Fix 2: robust standardization before Mahalanobis. Without this, the
    # latency features (thousands of ms with thousands of ms of jitter) drown
    # out the binary equivocation signal (0 or 1) and LedoitWolf can't recover
    # the scale difference via shrinkage alone.
    window_std, current_std = _robust_standardize(window_matrix, current_matrix)
    # Impute NaNs with 0 — the median in standardized coordinates. This is
    # only applied to the window stack (for fitting) and to *partial* NaNs on
    # observed current rows; fully-unobserved nodes are handled via observed_mask.
    window_stack = np.where(np.isnan(window_std), 0.0, window_std)

    # Exclude high-suspicion nodes from the fitting set so Byzantine behavior
    # cannot shift the Ledoit-Wolf mean/covariance toward itself.  The window
    # has shape (num_epochs * num_nodes, num_features); row i belongs to
    # nodes[i % num_nodes].  We mask out every row that belongs to a node
    # whose suspicion exceeds SUSPICION_GATE, then fit only on the remainder.
    if suspicion:
        num_nodes = len(nodes)
        trusted_mask = np.ones(window_stack.shape[0], dtype=bool)
        for row_idx in range(window_stack.shape[0]):
            node = nodes[row_idx % num_nodes]
            if float(suspicion.get(node, 0.0)) > SUSPICION_GATE:
                trusted_mask[row_idx] = False
        fit_stack = window_stack[trusted_mask]
        # Fall back to full window if too few trusted rows remain for fitting.
        if fit_stack.shape[0] < max(window_stack.shape[1] + 1, 3):
            fit_stack = window_stack
    else:
        fit_stack = window_stack

    scores = np.full(len(nodes), np.nan, dtype=float)
    if observed_mask.any():
        current_observed = current_std[observed_mask].copy()
        partial_mask = np.isnan(current_observed)
        if partial_mask.any():
            current_observed[partial_mask] = 0.0

        if scorer == "iforest":
            scores[observed_mask] = score_anomalies_iforest(fit_stack, current_observed, n, f)
        else:
            scores[observed_mask] = score_anomalies_mahalanobis(fit_stack, current_observed, n, f)

    # Fix H: dispositive equivocation override. `aggregate_epoch` already
    # reduces per-observer equivocation reports to a BFT supermajority vote:
    # column value 1.0 ⇔ at least 2f+1 honest observers reported equivocation
    # for this target, which is a *proof* of Byzantine behavior (a coalition
    # of size f cannot fabricate it). When this fires, override the soft
    # Mahalanobis score with 1.0 so the signal cannot be diluted by noisy
    # continuous features. Nodes with insufficient observations keep NaN for
    # equivocation and are unaffected.
    if "equivocation_count" in current_df.columns:
        equivocation = current_df.reindex(nodes)["equivocation_count"].to_numpy(dtype=float)
        override = np.where(np.isnan(equivocation), False, equivocation >= 1.0)
        if override.any():
            scores[override] = 1.0

    return pd.Series(scores, index=nodes, name="anomaly")


# ── Part 4 Stage 2: Trust update ─────────────────────────────────────────────

def update_trust(state: dict, anomaly: pd.Series) -> pd.Series:
    """
    Asymmetric EMA: suspicion rises fast (α=0.7) and decays slow (α=0.2).
    Mutates state['suspicion'] in place; returns trust = 1 − suspicion.
    """
    suspicion = state.setdefault("suspicion", {})
    for node, score in anomaly.items():
        if pd.isna(score):
            continue
        prev = float(suspicion.get(node, 0.0))
        score = float(score)
        if score > prev:
            new = FAST_ALPHA * score + (1.0 - FAST_ALPHA) * prev
        else:
            new = SLOW_ALPHA * score + (1.0 - SLOW_ALPHA) * prev
        suspicion[node] = new

    trust = {node: 1.0 - suspicion.get(node, 0.0) for node in anomaly.index}
    return pd.Series(trust, name="trust")


# ── Part 4 Stage 3: UCB weighting ────────────────────────────────────────────

def ucb_weights(
    trust: pd.Series,
    state: dict,
    c: float = DEFAULT_UCB_C,
) -> pd.DataFrame:
    """
    weight_j = trust_j + c * sqrt(ln(t) / (N_j_t + 1))

    N_j_t counts committee memberships in the last W stored epochs (from
    state['committee_history']). The +1 avoids log/0 for nodes that have
    never been selected.
    """
    history: list[list[str]] = state.get("committee_history", [])
    counts = {node: 0 for node in trust.index}
    for committee in history:
        for node in committee:
            if node in counts:
                counts[node] += 1

    t = max(int(state.get("epoch", 0)) + 1, 2)
    ln_t = math.log(t)

    # Fix 2: cap the exploration bonus at each node's own trust so UCB cannot
    # rescue a distrusted node by itself. A trusted node still gets full
    # exploration (trust ≥ bonus is the common case); a node with suspicion≈1
    # gets bonus≈0 and stays benched until fresh observations clear it.
    raw_bonus = {node: c * math.sqrt(ln_t / (counts[node] + 1)) for node in trust.index}
    bonus = {
        node: min(raw_bonus[node], max(float(trust.get(node, 0.0)), 0.0))
        for node in trust.index
    }
    df = pd.DataFrame({"trust": trust, "ucb_bonus": pd.Series(bonus)})
    df["weight"] = df["trust"] + df["ucb_bonus"]
    df["committee_count_window"] = pd.Series(counts)
    return df


# ── Part 5: Committee selection ──────────────────────────────────────────────

def select_committee(
    weights: pd.Series,
    q: int,
    suspicion: dict[str, float] | None = None,
    fallback_committee: list[str] | None = None,
) -> list[str]:
    """
    Deterministic top-Q selection. Floor weights at 0.05 so every node retains
    a non-zero chance of re-evaluation (liveness), then sort descending with
    ascending node-id as the tiebreaker.

    Fix 2: if `suspicion` is provided, nodes with suspicion > SUSPICION_GATE
    are excluded outright. If too few nodes remain eligible to fill q slots,
    we fall back (see Fix G below) rather than reintroducing a gated node.

    Fix G: when the gate leaves us under-full, prefer to keep the previous
    committee unchanged (`fallback_committee`) instead of picking top-q by
    weight. Returning top-q-by-weight in a poisoned state can reintroduce a
    known-Byzantine node; a no-op fallback is always at least as safe as the
    committee we already ran with.
    """
    floored = weights.clip(lower=FLOOR_WEIGHT)
    ordered = sorted(floored.items(), key=lambda kv: (-kv[1], kv[0]))
    q = max(1, min(q, len(ordered)))

    if suspicion is None:
        return [node for node, _ in ordered[:q]]

    eligible = [
        (node, w) for node, w in ordered
        if float(suspicion.get(node, 0.0)) <= SUSPICION_GATE
    ]
    if len(eligible) >= q:
        return [node for node, _ in eligible[:q]]

    if fallback_committee:
        print(
            f"⚠ select_committee: only {len(eligible)} nodes under "
            f"SUSPICION_GATE={SUSPICION_GATE}, need {q} — keeping previous committee",
            file=sys.stderr,
        )
        return sorted(fallback_committee)

    print(
        f"⚠ select_committee: only {len(eligible)} nodes under "
        f"SUSPICION_GATE={SUSPICION_GATE}, need {q} — falling back to top-q by weight",
        file=sys.stderr,
    )
    return [node for node, _ in ordered[:q]]


# ── Part 5b: Exploration schedule ───────────────────────────────────────────

def generate_exploration_schedule(
    all_nodes: list[str],
    n: int,
    f: int,
    num_exploration: int,
    seed: int = DEFAULT_EXPLORATION_SEED,
    noise: float = EXPLORATION_NOISE,
) -> list[list[str]]:
    """
    Pre-compute M-1 exploration committees using deficit-guided random exclusion.

    Returns a list of M-1 committees, where schedule[i] is the committee for
    epoch i+1 (epoch 0 uses the Go harness's seed committee).

    Each committee has exactly Q = ceil((n+f+1)/2) members.  The deficit term
    ensures each node is excluded roughly equally across the schedule, while
    the noise term adds randomness for diversity.

    Deterministic given `seed` — replaying the pipeline with the same seed
    reproduces the same schedule regardless of observation data.
    """
    q = math.ceil((n + f + 1) / 2)
    k = n - q  # nodes to exclude per committee

    if k <= 0 or num_exploration <= 1:
        return []

    rng = np.random.default_rng(seed)
    schedule: list[list[str]] = []
    exclusion_counts = {node: 0 for node in all_nodes}

    for i in range(num_exploration - 1):
        # Ideal cumulative exclusions per node after (i+1) rounds.
        ideal = (i + 1) * k / n
        scores = {
            node: (ideal - exclusion_counts[node]) + noise * rng.standard_normal()
            for node in all_nodes
        }

        # Exclude the k nodes with highest scores (tiebreak by node id).
        ranked = sorted(all_nodes, key=lambda nd: (-scores[nd], nd))
        excluded = set(ranked[:k])

        for nd in excluded:
            exclusion_counts[nd] += 1

        committee = sorted(nd for nd in all_nodes if nd not in excluded)
        schedule.append(committee)

    return schedule


# ── State persistence ────────────────────────────────────────────────────────

def load_state(state_path: str) -> dict:
    if not os.path.exists(state_path):
        return {"epoch": 0, "suspicion": {}, "committee_history": [], "known_nodes": []}
    with open(state_path, "r") as f:
        return json.load(f)


def save_state(state: dict, state_path: str) -> None:
    tmp = state_path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(state, f, indent=2, sort_keys=True)
    os.replace(tmp, state_path)


# ── Input loading ────────────────────────────────────────────────────────────

def _epoch_files(learning_dir: str) -> list[tuple[int, str, str]]:
    """Return sorted (epoch_num, epoch_csv, config_csv) triples."""
    out: list[tuple[int, str, str]] = []
    for name in os.listdir(learning_dir):
        if not name.startswith("epoch_") or not name.endswith(".csv"):
            continue
        try:
            n = int(name[len("epoch_"):-len(".csv")])
        except ValueError:
            continue
        epoch_csv = os.path.join(learning_dir, name)
        config_csv = os.path.join(learning_dir, f"config_{n}.csv")
        if not os.path.exists(config_csv):
            raise FileNotFoundError(f"missing config sidecar for {epoch_csv}")
        out.append((n, epoch_csv, config_csv))
    out.sort(key=lambda t: t[0])
    return out


def _committee_from_config(config_csv: str) -> list[str]:
    cfg = pd.read_csv(config_csv)
    # main.go writes booleans as Go's %v output: "true" / "false".
    mask = cfg["in_committee"].astype(str).str.lower().isin(["true", "1"])
    return sorted(cfg[mask]["node"].tolist())


def _all_nodes_from_config(config_csv: str) -> list[str]:
    return sorted(pd.read_csv(config_csv)["node"].tolist())


# ── Orchestration ────────────────────────────────────────────────────────────

def run_pipeline(
    learning_dir: str,
    window_size: int = DEFAULT_WINDOW_SIZE,
    scorer: str = "mahalanobis",
    ucb_c: float = DEFAULT_UCB_C,
    exploration_epochs: int = DEFAULT_EXPLORATION_EPOCHS,
    exploration_seed: int = DEFAULT_EXPLORATION_SEED,
) -> pd.DataFrame:
    """
    Replay the full pipeline over every available epoch in `learning_dir`,
    updating persistent state as we go, and return the final per-node report.

    Replaying from epoch 0 on each invocation keeps the harness stateless w.r.t.
    crashes — the state file is only a cache. Cheap because we keep at most
    `window_size` epochs in memory at once.
    """
    files = _epoch_files(learning_dir)
    if not files:
        raise ValueError(f"no epoch_*.csv files found in {learning_dir}")

    # Infer n, f from the final epoch's config + the latest run's known node count.
    all_nodes = _all_nodes_from_config(files[-1][2])
    n = len(all_nodes)
    # f is not stored — reuse the BFT bound n = 3f+1 ⇒ f = (n-1)//3.
    f = max((n - 1) // 3, 1)

    state_path = os.path.join(learning_dir, STATE_FILENAME)
    state = {"epoch": 0, "suspicion": {}, "committee_history": [], "known_nodes": all_nodes}

    window: deque[pd.DataFrame] = deque(maxlen=window_size)
    last_report: pd.DataFrame | None = None

    exploration_schedule = generate_exploration_schedule(
        all_nodes, n, f, exploration_epochs, seed=exploration_seed,
    )

    for epoch_num, epoch_csv, config_csv in files:
        obs_df = pd.read_csv(epoch_csv)
        aggregated = aggregate_epoch(obs_df, all_nodes, f)
        window.append(aggregated)

        # During exploration, don't update trust — the anomaly scores are
        # unreliable (Byzantine data poisons the Ledoit-Wolf baseline) and
        # would corrupt suspicion before the trust-based phase starts.
        in_exploration = exploration_schedule and epoch_num < exploration_epochs
        if in_exploration:
            anomaly = pd.Series(
                np.full(len(all_nodes), np.nan, dtype=float),
                index=all_nodes,
                name="anomaly",
            )
        else:
            anomaly = score_anomalies(
                list(window), aggregated, n=n, f=f, scorer=scorer,
                suspicion=state.get("suspicion", {}),
            )
        trust = update_trust(state, anomaly)
        ucb_df = ucb_weights(trust, state, c=ucb_c)

        # Load the actual committee used for this epoch up-front so we can
        # both pass it to select_committee (as the Fix G no-op fallback) and
        # append it to committee_history below.
        actual_committee = _committee_from_config(config_csv)

        q = math.ceil((n + f + 1) / 2)

        # During exploration, use pre-computed diverse committees so the
        # anomaly detector builds a clean, balanced training baseline.
        # After exploration, switch to trust-based selection.
        next_epoch = epoch_num + 1
        next_in_exploration = exploration_schedule and next_epoch < exploration_epochs
        if next_in_exploration:
            selected = exploration_schedule[next_epoch - 1]
        else:
            selected = select_committee(
                ucb_df["weight"],
                q,
                suspicion=state.get("suspicion", {}),
                fallback_committee=actual_committee,
            )

        # Record the *actual* committee used for this epoch (from config) so
        # UCB's N_j_t reflects realized exploration, not our recommendation.
        history = state.setdefault("committee_history", [])
        history.append(actual_committee)
        if len(history) > window_size:
            del history[: len(history) - window_size]

        state["epoch"] = int(epoch_num)
        state["known_nodes"] = all_nodes

        # Build a report row per node, oriented so main.go can parse it.
        report = pd.DataFrame({
            "node": list(anomaly.index),
            "anomaly_score": [1.0 - state["suspicion"].get(node, 0.0) for node in anomaly.index],
            "raw_anomaly": anomaly.values,
            "suspicion": [state["suspicion"].get(node, 0.0) for node in anomaly.index],
            "trust": ucb_df["trust"].reindex(anomaly.index).values,
            "ucb_bonus": ucb_df["ucb_bonus"].reindex(anomaly.index).values,
            "weight": ucb_df["weight"].reindex(anomaly.index).values,
            "committee_count_window": ucb_df["committee_count_window"].reindex(anomaly.index).values,
        })
        report["is_anomaly"] = report["suspicion"] > ANOMALY_IS_ANOMALY_THRESHOLD
        report["suggested_committee"] = report["node"].isin(selected)
        last_report = report

    save_state(state, state_path)
    assert last_report is not None
    # Sort by weight desc, node id asc — same deterministic order as Part 5.
    last_report = last_report.sort_values(
        ["weight", "node"], ascending=[False, True]
    ).reset_index(drop=True)
    return last_report


# ── CLI ──────────────────────────────────────────────────────────────────────

def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("learning_dir", help="directory with epoch_*.csv and config_*.csv")
    parser.add_argument("window_size", nargs="?", type=int, default=DEFAULT_WINDOW_SIZE)
    parser.add_argument("--scorer", choices=["mahalanobis", "iforest"], default="mahalanobis")
    parser.add_argument("--ucb-c", type=float, default=DEFAULT_UCB_C)
    parser.add_argument("--exploration-epochs", type=int, default=DEFAULT_EXPLORATION_EPOCHS,
                        help="number of exploration epochs with pre-computed diverse committees")
    parser.add_argument("--exploration-seed", type=int, default=DEFAULT_EXPLORATION_SEED,
                        help="RNG seed for exploration schedule")
    args = parser.parse_args(argv)

    report = run_pipeline(
        args.learning_dir,
        window_size=args.window_size,
        scorer=args.scorer,
        ucb_c=args.ucb_c,
        exploration_epochs=args.exploration_epochs,
        exploration_seed=args.exploration_seed,
    )

    print("\n=== Adaptive Committee Selection ===\n")
    # Pandas table; test/learn/main.go parses the node/anomaly_score/is_anomaly/
    # suggested_committee columns out of this.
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