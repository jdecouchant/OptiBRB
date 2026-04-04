"""
Byzantine Node Detection via Isolation Forest with dual-view aggregation

Committee-aware variant. Each epoch runs BRB on a committee (subset of nodes).
Only committee members participate in echo/ready phases, so echo/ready features
are structurally undefined for non-committee members and must be masked as NaN.

Features per node per epoch:
  - Inbound:   median of what others report about this node (Byzantine-robust)
  - Outbound:  summary of what this node reports about others
  - Consensus deviation: how much this node's reports diverge from honest majority
  - Committee metadata: membership fraction, participation counts

Trained on a sliding window of K epochs. Outputs anomaly scores per node.
"""

import math
import os
import glob
import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest

# ── Configuration ────────────────────────────────────────────────────────────

N = 7       # total number of processes
F = 1       # max number of Byzantine processes
K = 10      # sliding window size (number of epochs)

# Features that are ONLY meaningful when the node is in the committee.
# Non-committee nodes don't participate in echo/ready, so these are
# structurally undefined (NaN, not 0) for them.
COMMITTEE_ONLY_RAW = ["q_echo_silence_rate", "ready_silence_rate"]

# Features that are always valid (all nodes can broadcast and deliver)
ALWAYS_VALID_RAW = [
    "send_silence_rate",
    "equivocation_count",
    "instances_observed",
    "recovery_rate",
]

ALL_RAW_FEATURES = ALWAYS_VALID_RAW + COMMITTEE_ONLY_RAW

USE_UCB = True
UCB_C = 0.5
UCB_COMMITTEE_SIZE = math.ceil((N + F + 1) / 2)


def normalize_minmax_to_unit_interval(values: pd.Series) -> pd.Series:
    """
    Min-max normalize to [0,1]. If all values are equal, return 0.5 for all.
    """
    v = values.astype(float)
    vmin = float(v.min())
    vmax = float(v.max())
    if np.isclose(vmax, vmin):
        return pd.Series(0.5, index=v.index)
    return (v - vmin) / (vmax - vmin)


# ── Loading ──────────────────────────────────────────────────────────────────

def load_epochs(
    epoch_dir: str, window_size: int
) -> list[tuple[int, pd.DataFrame, pd.DataFrame]]:
    """
    Load the last `window_size` epoch CSVs and their configs from a directory.
    Expects:
      - epoch_0.csv, epoch_1.csv, ...       (observation data)
      - config_0.csv, config_1.csv, ...     (committee membership)

    Config CSV format:
      node,in_committee
      node-0,True
      node-1,False
      ...

    Returns list of (epoch_number, obs_df, config_df) sorted by epoch number.
    """
    pattern = os.path.join(epoch_dir, "epoch_*.csv")
    files = glob.glob(pattern)

    epoch_files = []
    for f in files:
        basename = os.path.basename(f)
        try:
            epoch_num = int(basename.replace("epoch_", "").replace(".csv", ""))
            epoch_files.append((epoch_num, f))
        except ValueError:
            continue

    epoch_files.sort(key=lambda x: x[0])
    epoch_files = epoch_files[-window_size:]

    result = []
    for epoch_num, obs_path in epoch_files:
        config_path = os.path.join(epoch_dir, f"config_{epoch_num}.csv")
        if not os.path.exists(config_path):
            raise FileNotFoundError(
                f"Missing config file for epoch {epoch_num}: {config_path}"
            )

        obs_df = pd.read_csv(obs_path)
        config_df = pd.read_csv(config_path)
        result.append((epoch_num, obs_df, config_df))

    return result


def get_committee_set(config_df: pd.DataFrame) -> set[str]:
    """Extract the set of nodes that are in the committee for this epoch."""
    return set(config_df[config_df["in_committee"] == True]["node"].tolist())


# ── Per-Epoch Aggregation ────────────────────────────────────────────────────

def compute_consensus(
    epoch_df: pd.DataFrame, committee: set[str]
) -> dict[str, pd.Series]:
    """
    Compute the Byzantine-robust consensus (median) for each target across all
    observers.

    For committee-only features (echo/ready), only committee-member observers
    reporting on committee-member targets contribute.
    """
    consensus = {}

    for feat in ALWAYS_VALID_RAW:
        consensus[feat] = epoch_df.groupby("target")[feat].median()

    # for committee-only features, filter to committee observers and targets
    committee_rows = epoch_df[
        (epoch_df["process"].isin(committee)) & (epoch_df["target"].isin(committee))
    ]
    for feat in COMMITTEE_ONLY_RAW:
        if not committee_rows.empty:
            consensus[feat] = committee_rows.groupby("target")[feat].median()
        else:
            consensus[feat] = pd.Series(dtype=float)

    return consensus


def compute_inbound_features(
    epoch_df: pd.DataFrame, node: str, committee: set[str]
) -> dict:
    """
    Aggregate what other processes report about `node` (as target).
    Uses median for robustness against up to f liars.

    If node is NOT in the committee, echo/ready inbound features are NaN
    (structurally undefined — nobody can observe its echo/ready behavior).
    """
    inbound = epoch_df[epoch_df["target"] == node]
    in_committee = node in committee

    if inbound.empty:
        return {
            "in_med_send_silence": np.nan,
            "in_med_echo_silence": np.nan,
            "in_med_ready_silence": np.nan,
            "in_med_equivocations": np.nan,
            "in_med_recovery": np.nan,
            "in_peers_observing": 0,
            "in_instances_as_target": 0,
        }

    # always-valid features: computed from all observers
    features = {
        "in_med_send_silence": inbound["send_silence_rate"].median(),
        "in_med_equivocations": inbound["equivocation_count"].median(),
        "in_med_recovery": inbound["recovery_rate"].median(),
        "in_peers_observing": inbound["process"].nunique(),
        "in_instances_as_target": inbound["instances_observed"].sum(),
    }

    # committee-only features: only valid if target is in committee,
    # and only from committee-member observers
    if in_committee:
        committee_inbound = inbound[inbound["process"].isin(committee)]
        if not committee_inbound.empty:
            features["in_med_echo_silence"] = committee_inbound[
                "q_echo_silence_rate"
            ].median()
            features["in_med_ready_silence"] = committee_inbound[
                "ready_silence_rate"
            ].median()
        else:
            features["in_med_echo_silence"] = np.nan
            features["in_med_ready_silence"] = np.nan
    else:
        features["in_med_echo_silence"] = np.nan
        features["in_med_ready_silence"] = np.nan

    return features


def compute_outbound_features(
    epoch_df: pd.DataFrame, node: str, committee: set[str]
) -> dict:
    """
    Aggregate what `node` (as observer) reports about others.

    If node is NOT in the committee, it cannot observe echo/ready phases,
    so those outbound features are NaN.
    """
    outbound = epoch_df[epoch_df["process"] == node]
    in_committee = node in committee

    if outbound.empty:
        return {
            "out_med_send_silence": np.nan,
            "out_med_echo_silence": np.nan,
            "out_med_ready_silence": np.nan,
            "out_sum_equivocations": np.nan,
            "out_med_recovery": np.nan,
            "out_std_recovery": np.nan,
            "out_peers_observed": 0,
            "out_instances_observed": 0,
        }

    features = {
        "out_med_send_silence": outbound["send_silence_rate"].median(),
        "out_sum_equivocations": outbound["equivocation_count"].sum(),
        "out_med_recovery": outbound["recovery_rate"].median(),
        "out_std_recovery": outbound["recovery_rate"].std(ddof=0),
        "out_peers_observed": outbound["target"].nunique(),
        "out_instances_observed": outbound["instances_observed"].sum(),
    }

    if in_committee:
        # echo/ready observations only about other committee members
        committee_outbound = outbound[outbound["target"].isin(committee)]
        if not committee_outbound.empty:
            features["out_med_echo_silence"] = committee_outbound[
                "q_echo_silence_rate"
            ].median()
            features["out_med_ready_silence"] = committee_outbound[
                "ready_silence_rate"
            ].median()
        else:
            features["out_med_echo_silence"] = np.nan
            features["out_med_ready_silence"] = np.nan
    else:
        features["out_med_echo_silence"] = np.nan
        features["out_med_ready_silence"] = np.nan

    return features


def compute_consensus_deviation_features(
    epoch_df: pd.DataFrame,
    node: str,
    committee: set[str],
    consensus: dict[str, pd.Series],
) -> dict:
    """
    Measure how much `node`'s outbound reports deviate from the Byzantine-robust
    consensus. Committee-only deviations only computed for committee members.
    """
    outbound = epoch_df[epoch_df["process"] == node]
    in_committee = node in committee

    if outbound.empty:
        return {
            "dev_send_silence": np.nan,
            "dev_echo_silence": np.nan,
            "dev_ready_silence": np.nan,
            "dev_recovery": np.nan,
        }

    deviations = {}

    # always-valid deviation features
    for feat, short_name in [
        ("send_silence_rate", "dev_send_silence"),
        ("recovery_rate", "dev_recovery"),
    ]:
        per_target_dev = []
        for _, row in outbound.iterrows():
            target = row["target"]
            if target in consensus[feat].index:
                dev = abs(row[feat] - consensus[feat][target])
                per_target_dev.append(dev)
        deviations[short_name] = (
            np.mean(per_target_dev) if per_target_dev else np.nan
        )

    # committee-only deviation features
    if in_committee:
        committee_outbound = outbound[outbound["target"].isin(committee)]
        for feat, short_name in [
            ("q_echo_silence_rate", "dev_echo_silence"),
            ("ready_silence_rate", "dev_ready_silence"),
        ]:
            per_target_dev = []
            for _, row in committee_outbound.iterrows():
                target = row["target"]
                if target in consensus[feat].index:
                    dev = abs(row[feat] - consensus[feat][target])
                    per_target_dev.append(dev)
            deviations[short_name] = (
                np.mean(per_target_dev) if per_target_dev else np.nan
            )
    else:
        deviations["dev_echo_silence"] = np.nan
        deviations["dev_ready_silence"] = np.nan

    return deviations


def aggregate_epoch(
    epoch_df: pd.DataFrame, config_df: pd.DataFrame
) -> pd.DataFrame:
    """
    Build one feature vector per node for a single epoch.
    Includes committee membership flag and committee-aware masking.
    """
    committee = get_committee_set(config_df)
    all_nodes = sorted(
        set(epoch_df["process"].unique())
        | set(epoch_df["target"].unique())
        | set(config_df["node"].unique())
    )
    consensus = compute_consensus(epoch_df, committee)

    rows = []
    for node in all_nodes:
        row = {"node": node, "in_committee": 1 if node in committee else 0}
        row.update(compute_inbound_features(epoch_df, node, committee))
        row.update(compute_outbound_features(epoch_df, node, committee))
        row.update(
            compute_consensus_deviation_features(
                epoch_df, node, committee, consensus
            )
        )
        rows.append(row)

    return pd.DataFrame(rows)


# ── Sliding Window Training ──────────────────────────────────────────────────

FEATURE_COLUMNS = [
    # committee metadata
    "in_committee",
    # inbound
    "in_med_send_silence",
    "in_med_echo_silence",
    "in_med_ready_silence",
    "in_med_equivocations",
    "in_med_recovery",
    "in_peers_observing",
    "in_instances_as_target",
    # outbound
    "out_med_send_silence",
    "out_med_echo_silence",
    "out_med_ready_silence",
    "out_sum_equivocations",
    "out_med_recovery",
    "out_std_recovery",
    "out_peers_observed",
    "out_instances_observed",
    # consensus deviation
    "dev_send_silence",
    "dev_echo_silence",
    "dev_ready_silence",
    "dev_recovery",
]

# After stacking across epochs, in_committee becomes committee_fraction
TRAINING_FEATURE_COLUMNS = [
    "committee_fraction",
] + [c for c in FEATURE_COLUMNS if c != "in_committee"]


def build_training_data(
    epochs: list[tuple[int, pd.DataFrame, pd.DataFrame]],
) -> pd.DataFrame:
    """
    Aggregate each epoch and stack into a single DataFrame.
    One row per (node, epoch). Also computes committee_fraction across the window.
    """
    all_rows = []
    for epoch_num, obs_df, config_df in epochs:
        agg = aggregate_epoch(obs_df, config_df)
        agg["epoch"] = epoch_num
        all_rows.append(agg)

    stacked = pd.concat(all_rows, ignore_index=True)

    # compute committee_fraction: fraction of epochs each node was in committee
    committee_frac = (
        stacked.groupby("node")["in_committee"]
        .mean()
        .reset_index()
        .rename(columns={"in_committee": "committee_fraction"})
    )
    stacked = stacked.merge(committee_frac, on="node")

    return stacked


def impute_missing(df: pd.DataFrame, feature_cols: list[str]) -> pd.DataFrame:
    """
    Median-impute NaN values. NaNs arise from:
      1. Non-committee members (echo/ready features structurally undefined)
      2. Nodes with no inbound observations (never appeared as target)

    The count features (in_peers_observing, out_peers_observed) and
    committee_fraction already encode the structural missingness,
    so imputing rate features with the global median is safe.
    """
    df = df.copy()
    for col in feature_cols:
        if df[col].isna().any():
            median_val = df[col].median()
            fill_val = median_val if not np.isnan(median_val) else 0.0
            df[col] = df[col].fillna(fill_val)
    return df


def detect_byzantine(
    epoch_dir: str,
    window_size: int = K,
    contamination: float | str = "auto",
    random_state: int = 42,
    ucb_c: float = UCB_C,
    ucb_committee_size: int = UCB_COMMITTEE_SIZE,
) -> pd.DataFrame:
    """
    Main entry point. Loads the last `window_size` epochs, aggregates features,
    trains an Isolation Forest, and returns anomaly scores per node.

    Returns a DataFrame with columns:
      - node: process identifier
      - anomaly_score: continuous score (lower = more anomalous)
      - is_anomaly: boolean flag
    """
    epochs = load_epochs(epoch_dir, window_size)
    if not epochs:
        raise ValueError(f"No epoch CSVs found in {epoch_dir}")

    training_data = build_training_data(epochs)
    training_data = impute_missing(training_data, TRAINING_FEATURE_COLUMNS)

    # train isolation forest
    iof = IsolationForest(
        n_estimators=200,
        contamination=contamination,
        random_state=random_state,
    )
    X = training_data[TRAINING_FEATURE_COLUMNS].values
    iof.fit(X)

    latest = training_data[training_data["epoch"] == training_data["epoch"].max()].copy()
    X_latest = latest[TRAINING_FEATURE_COLUMNS].values
    latest["anomaly_score"] = iof.decision_function(X_latest)

    node_scores = (
        latest[["node", "anomaly_score"]]
        .sort_values("anomaly_score")
        .reset_index(drop=True)
    )

    if USE_UCB:
        # UCB selection score:
        # selection_score(node) = normalized_IF_score(node) + c * sqrt(log(t) / (n_i + 1))
        # - normalized_IF_score: IF decision_function output normalized to [0,1] across nodes
        # - t: total epochs elapsed so far (based on max epoch index)
        # - n_i: number of times node i was in committee within the sliding window
        # - c: exploration weight

        # Normalize IF score to [0,1] (higher = more normal / safer)
        node_scores["normalized_if_score"] = normalize_minmax_to_unit_interval(
            node_scores["anomaly_score"]
        )

        # Count committee participation within the sliding window (n_i)
        committee_counts = (
            training_data.groupby("node")["in_committee"]
            .sum()
            .astype(int)
            .reset_index()
            .rename(columns={"in_committee": "committee_count_window"})
        )
        node_scores = node_scores.merge(committee_counts, on="node", how="left")
        node_scores["committee_count_window"] = node_scores[
            "committee_count_window"
        ].fillna(0).astype(int)

        # Total epochs elapsed so far (t)
        t = int(training_data["epoch"].max()) + 1
        t = max(t, 1)

        node_scores["ucb_bonus"] = ucb_c * np.sqrt(
            (np.log(t) / (node_scores["committee_count_window"] + 1))
        )
        node_scores["selection_score"] = (
            node_scores["normalized_if_score"] + node_scores["ucb_bonus"]
        )

        # Rank by UCB selection score (descending = better) and mark suggested committee
        node_scores = node_scores.sort_values(
            "selection_score", ascending=False
        ).reset_index(drop=True)
        committee_size = int(max(1, min(ucb_committee_size, len(node_scores))))
        node_scores["ucb_rank"] = np.arange(1, len(node_scores) + 1)
        node_scores["suggested_committee"] = node_scores["ucb_rank"] <= committee_size

    # training_data["anomaly_score"] = iof.decision_function(X)

    # # aggregate scores per node across epochs (mean)
    # node_scores = (
    #     training_data.groupby("node")["anomaly_score"]
    #     .mean()
    #     .reset_index()
    #     .sort_values("anomaly_score")
    # )

    # Always populate suggested committee for downstream consumers.
    if "suggested_committee" not in node_scores.columns:
        committee_size = int(max(1, min(ucb_committee_size, len(node_scores))))
        # Higher IF score => more normal/safer.
        top_nodes = (
            node_scores.sort_values("anomaly_score", ascending=False)["node"]
            .head(committee_size)
            .tolist()
        )
        node_scores["suggested_committee"] = node_scores["node"].isin(top_nodes)

    node_scores["is_anomaly"] = node_scores["anomaly_score"] < 0

    return node_scores


# ── CLI ──────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    import sys

    if len(sys.argv) < 2:
        print("Usage: python byzantine_if.py <epoch_dir> [window_size]")
        print("  epoch_dir:    directory with epoch_*.csv and config_*.csv")
        print("  window_size:  number of recent epochs to use (default: 10)")
        sys.exit(1)

    epoch_dir = sys.argv[1]
    window_size = int(sys.argv[2]) if len(sys.argv) > 2 else K

    results = detect_byzantine(epoch_dir, window_size=window_size)

    print("\n=== Byzantine Detection Results ===\n")
    print(results.to_string(index=False))
    print()

    anomalies = results[results["is_anomaly"]]
    if not anomalies.empty:
        print(f"Suspected Byzantine nodes: {anomalies['node'].tolist()}")
    else:
        print("No anomalies detected.")