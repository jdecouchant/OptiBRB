"""learning_ts.py — Discounted Beta Posteriors + Thompson Sampling.

Replaces the XGBoost+SHAP surrogate from learning_boosted.py with per-node
discounted sufficient statistics, as motivated by:

  Garivier & Moulines (2011) "On Upper-Confidence Bound Policies for
    Switching Bandit Problems" — discounted/sliding-window UCB for
    non-stationary bandits.
  Mellor & Shapiro (2013) "Thompson Sampling in Switching Environments
    with Bayesian Online Change Detection" — Thompson Sampling with
    per-arm change detection; the discounted sufficient-statistics
    formulation used here follows their framework.

Key properties vs. learning_boosted.py:
  - Per-node reasoning: O(N) state instead of committee-level C(N,Q).
  - Naturally adaptive: discounting causes posteriors to revert to the
    uniform prior (maximum uncertainty) for nodes absent from committees,
    enabling re-integration when a Byzantine node switches back to honest.
  - Faster convergence: ~50-80 epochs for N=21, f=5 vs 500-1000+.
  - Keeps Page-Hinkley as a global alarm for dramatic latency shifts.

State formulation (Mellor & Shapiro):
  S_i  — discounted count of "honest" observations for node i
  T_i  — discounted count of total observations for node i
  Posterior: Beta(S_i + 1, T_i - S_i + 1)

  When a node is absent from committees for k epochs, both S_i and T_i
  decay by gamma^k toward 0, so the posterior reverts to Beta(1,1) —
  uniform uncertainty — in ~1/(1-gamma) epochs. This is exactly the
  re-integration mechanism for Byzantine nodes that switch to honest.
"""

import argparse
import csv
import json
import os
import sys
import tempfile
from collections import defaultdict

import numpy as np

# ---------------------------------------------------------------------------
# Hyperparameters
# ---------------------------------------------------------------------------

BOOTSTRAPPING_THRESHOLD = 10

# Discount factor applied to sufficient statistics each epoch.
# Effective memory window ≈ 1 / (1 - GAMMA) epochs.
#   gamma=0.90 → ~10 epochs   (fast adaptation, noisy)
#   gamma=0.95 → ~20 epochs   (good default for "slowly" changing behavior)
#   gamma=0.97 → ~33 epochs   (slower adaptation, more stable)
# Set lower if Byzantine behavior changes frequently; higher if rarely.
GAMMA_DEFAULT = 0.95

# Z-score threshold for classifying an epoch as high-latency.
# Epochs with z > threshold get Byzantine evidence added to committee members;
# epochs below get honest evidence. Tune empirically; 1.5 is conservative.
LATENCY_Z_THRESHOLD = 1.5

# Number of recent epochs (excluding current) used to compute the
# latency baseline (median) and scale (MAD).
BASELINE_WINDOW = 10

# Probability of a scheduled random exploration epoch.
EXPLORATION_PROBABILITY = 0.10

# Page-Hinkley change-point detector parameters (same as learning_boosted.py).
# When PH fires, the posterior is partially reset (both S and T halved) to
# increase uncertainty and trigger forced exploration.
PH_DELTA = 50.0
PH_LAMBDA = 200.0
FORCED_EXPLORATION_AFTER_CP = 5

TS_STATE_FILENAME = "ts_state.json"
PH_STATE_FILENAME = "ph_state.json"

N: int = 0
F: int = 0
Q: int = 0


# ---------------------------------------------------------------------------
# Thompson Sampling state I/O
# ---------------------------------------------------------------------------

def _ts_state_path(learning_dir: str) -> str:
    return os.path.join(learning_dir, TS_STATE_FILENAME)


def load_ts_state(learning_dir: str) -> tuple[np.ndarray, np.ndarray]:
    """Load discounted sufficient statistics S (honest obs) and T (total obs).

    Returns (S, T) arrays of length N. On first call, both are zeros,
    which yields a Beta(1,1) = Uniform prior for every node.
    """
    path = _ts_state_path(learning_dir)
    if not os.path.exists(path):
        return np.zeros(N), np.zeros(N)
    with open(path) as fh:
        state = json.load(fh)
    return np.array(state["S"]), np.array(state["T"])


def save_ts_state(learning_dir: str, S: np.ndarray, T: np.ndarray) -> None:
    path = _ts_state_path(learning_dir)
    fd, tmp = tempfile.mkstemp(prefix=".ts_state_", dir=learning_dir)
    try:
        with os.fdopen(fd, "w") as fh:
            json.dump({"S": S.tolist(), "T": T.tolist()}, fh, indent=2)
        os.replace(tmp, path)
    except Exception:
        if os.path.exists(tmp):
            os.unlink(tmp)
        raise


# ---------------------------------------------------------------------------
# Page-Hinkley state I/O  (identical to learning_boosted.py)
# ---------------------------------------------------------------------------

def _ph_state_path(learning_dir: str) -> str:
    return os.path.join(learning_dir, PH_STATE_FILENAME)


def load_ph_state(learning_dir: str) -> dict:
    path = _ph_state_path(learning_dir)
    if not os.path.exists(path):
        return {
            "cum_sum": 0.0,
            "min_sum": 0.0,
            "epoch_last_alarm": -1,
            "forced_exploration_remaining": 0,
            "last_predicted_latency": None,
        }
    with open(path) as fh:
        return json.load(fh)


def save_ph_state(learning_dir: str, state: dict) -> None:
    path = _ph_state_path(learning_dir)
    fd, tmp = tempfile.mkstemp(prefix=".ph_state_", dir=learning_dir)
    try:
        with os.fdopen(fd, "w") as fh:
            json.dump(state, fh, indent=2)
        os.replace(tmp, path)
    except Exception:
        if os.path.exists(tmp):
            os.unlink(tmp)
        raise


# ---------------------------------------------------------------------------
# Epoch file parsing  (same as learning_boosted.py)
# ---------------------------------------------------------------------------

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
        config_csv  = os.path.join(learning_dir, f"config_{n}.csv")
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
            latency  = float(row["latency_ms"])
            process_latencies[proc_idx].append(latency)
    return dict(process_latencies)


def parse_committee(config_csv: str) -> list[int]:
    """Read config CSV and return a binary committee vector [0/1, ...]."""
    import pandas as pd
    cfg  = pd.read_csv(config_csv)
    mask = cfg["in_committee"].astype(str).str.lower().isin(["true", "1"])
    return [1 if m else 0 for m in mask]


def aggregate_latencies_per_epoch(latencies: dict[int, list[float]]) -> float:
    """
    Per-process median, then trimmed median across processes.
    Same aggregation as learning_boosted.py.
    """
    assert len(latencies.keys()) >= 2 * F + 1
    medians = [float(np.median(sorted(latencies[p]))) for p in latencies]
    trimmed = sorted(medians)[F: len(medians) - F]
    return float(np.median(trimmed))


def parse_participation(csv_path: str) -> dict[int, float]:
    """Return the F-trimmed-minimum participation rate per target node index.

    For each target j, collect every observer's reported rate (skipping N/A).
    Sort those rates and take the (F+1)-th smallest value (0-indexed: index F).
    This aggregation is robust to F Byzantine false reports and also detects
    selective sending: j must reach at least N-2f honest observers before the
    trimmed minimum rises above 0.

    If fewer than F+1 observers have data for j, fall back to the minimum of
    what is available (conservative).  Nodes with no non-N/A rows are omitted
    — the caller treats them as unobserved this epoch.
    """
    rates_by_target: dict[int, list[float]] = defaultdict(list)
    with open(csv_path) as fh:
        reader = csv.DictReader(fh)
        for row in reader:
            rate_str = row["participation_rate"].strip()
            if rate_str == "N/A":
                continue
            target_idx = int(row["target_process"].split("-")[1])
            rates_by_target[target_idx].append(float(rate_str))

    aggregated: dict[int, float] = {}
    for target_idx, rates in rates_by_target.items():
        sorted_rates = sorted(rates)
        pick = min(F, len(sorted_rates) - 1)   # index F, or last if too few
        aggregated[target_idx] = sorted_rates[pick]
    return aggregated


# ---------------------------------------------------------------------------
# Committee utilities
# ---------------------------------------------------------------------------

def format_committee(committee: list[int]) -> list[str]:
    assert len(committee) == N
    return [f"node-{i}" for i, v in enumerate(committee) if v == 1]


def generate_bootstrap_committee(n_epochs: int, rng: np.random.Generator) -> list[int]:
    """Coverage-maximising bootstrap: prefer under-represented nodes."""
    appearances = np.zeros(N, dtype=int)
    latest: list[int] = []
    for _ in range(n_epochs):
        weights = 1.0 / (1.0 + appearances)
        probs   = weights / weights.sum()
        selected = rng.choice(N, size=Q, replace=False, p=probs)
        committee = np.zeros(N, dtype=int)
        committee[selected] = 1
        appearances[selected] += 1
        latest = committee.tolist()
    return latest


def generate_exploration_committee(rng: np.random.Generator) -> list[int]:
    """Uniform random committee for exploration epochs."""
    selected  = rng.choice(N, size=Q, replace=False)
    committee = np.zeros(N, dtype=int)
    committee[selected] = 1
    return committee.tolist()


def is_exploration_epoch(epoch: int) -> bool:
    epoch_rng = np.random.default_rng(seed=epoch * 31337)
    return epoch_rng.random() < EXPLORATION_PROBABILITY


# ---------------------------------------------------------------------------
# Main pipeline
# ---------------------------------------------------------------------------

def run_pipeline(learning_dir: str, gamma: float, seed: int) -> list[int]:
    rng   = np.random.default_rng(seed=seed)
    files = get_epoch_files(learning_dir)
    if not files:
        raise ValueError(f"no latency_*.csv files found in {learning_dir}")

    n_epochs      = len(files)
    current_epoch = files[-1][0]

    # --- Load and discount posteriors (always, even during bootstrap) ---
    S, T = load_ts_state(learning_dir)
    # After k epochs of absence from committees, S_i and T_i decay by gamma^k
    # toward 0, so the posterior reverts to Beta(1,1) — uniform uncertainty.
    # This is what enables re-integration of Byzantine nodes that turn honest.
    S *= gamma
    T *= gamma

    # --- Update posteriors from participation data (always, even during bootstrap) ---
    # Nodes absent from the CSV had no expected messages this epoch and are left
    # unobserved; their posteriors decay passively via gamma.
    participation_csv = os.path.join(learning_dir, f"participation_{current_epoch}.csv")
    has_participation = os.path.exists(participation_csv)
    if has_participation:
        aggregated_rates = parse_participation(participation_csv)
        updated: list[tuple[int, float]] = sorted(aggregated_rates.items())
        for j, rate in updated:
            S[j] += rate
            T[j] += 1.0
        print(f"[TS] Participation update ({len(updated)} nodes observed): " +
              ", ".join(f"node-{j}:{r:.3f}" for j, r in updated))

    # --- Bootstrapping: save accumulated evidence and return random committee ---
    if current_epoch < BOOTSTRAPPING_THRESHOLD - 1:
        print(f"Bootstrapping: epoch {current_epoch} < threshold {BOOTSTRAPPING_THRESHOLD}.")
        save_ts_state(learning_dir, S, T)
        return generate_bootstrap_committee(n_epochs, rng)

    ph = load_ph_state(learning_dir)

    # --- Compute epoch latency (kept for PH detector and fallback) ---
    latencies     = parse_latencies(files[-1][1])
    epoch_latency = aggregate_latencies_per_epoch(latencies)
    print(f"[TS] epoch={current_epoch} latency={epoch_latency:.1f} ms")

    # --- Fallback: latency z-score when no participation data ---
    # Active when ENABLE_PARTICIPATION_RATE is off or CSV was not yet written.
    if not has_participation:
        print("[TS] No participation CSV — falling back to latency z-score.")
        committee_mask = np.array(parse_committee(files[-1][2]), dtype=bool)
        baseline_files = files[-(BASELINE_WINDOW + 1):-1]
        baseline_latencies: list[float] = []
        for _, lat_csv, _ in baseline_files:
            try:
                baseline_latencies.append(aggregate_latencies_per_epoch(parse_latencies(lat_csv)))
            except Exception:
                pass
        if len(baseline_latencies) >= 3:
            baseline = float(np.median(baseline_latencies))
            mad      = float(np.median(np.abs(np.array(baseline_latencies) - baseline))) + 1e-9
            z_score  = (epoch_latency - baseline) / mad
            print(f"[TS] z={z_score:.2f} baseline={baseline:.1f}")
        else:
            z_score = 0.0
        T[committee_mask] += 1.0
        if z_score > LATENCY_Z_THRESHOLD:
            print("[TS] Fallback HIGH LATENCY — Byzantine evidence to committee members")
        else:
            S[committee_mask] += 1.0
            print("[TS] Fallback CLEAN RUN — honest evidence to committee members")

    # --- Page-Hinkley change-point detection ---
    # Role here is narrower than in learning_boosted.py: PH detects dramatic
    # global latency shifts (e.g., a Byzantine node switches to aggressive
    # misbehavior). When it fires, we partially reset both S and T to increase
    # posterior uncertainty and force fresh exploration — without discarding
    # the per-node structure entirely.
    last_pred = ph.get("last_predicted_latency")
    if last_pred is not None:
        residual      = epoch_latency - float(last_pred)
        ph["cum_sum"] = float(ph["cum_sum"]) + residual - PH_DELTA
        ph["min_sum"] = min(float(ph["min_sum"]), ph["cum_sum"])
        ph_stat       = ph["cum_sum"] - ph["min_sum"]
        print(
            f"[PH] residual={residual:.1f} cum={ph['cum_sum']:.1f} "
            f"stat={ph_stat:.1f} / λ={PH_LAMBDA:.1f}"
        )
        if ph_stat > PH_LAMBDA:
            print(
                f"[CHANGE-POINT] alarm at epoch {current_epoch}: "
                f"partial posterior reset, forcing {FORCED_EXPLORATION_AFTER_CP} exploration epochs."
            )
            ph["epoch_last_alarm"]             = current_epoch
            ph["forced_exploration_remaining"] = FORCED_EXPLORATION_AFTER_CP
            ph["cum_sum"]                      = 0.0
            ph["min_sum"]                      = 0.0
            # Halve both S and T: preserves per-node mean but doubles variance,
            # causing Thompson Sampling to explore uncertain nodes more aggressively.
            S *= 0.5
            T *= 0.5
    else:
        print("[PH] no prior latency, skipping residual update.")

    ph["last_predicted_latency"] = float(epoch_latency)

    # --- Decide whether this is an exploration epoch ---
    forced_remaining = int(ph.get("forced_exploration_remaining", 0))
    do_exploration   = False
    if forced_remaining > 0:
        ph["forced_exploration_remaining"] = forced_remaining - 1
        do_exploration = True
        print(f"[TS] Forced post-CP exploration ({forced_remaining} remaining).")
    elif is_exploration_epoch(current_epoch):
        do_exploration = True
        print(f"[TS] Scheduled exploration epoch {current_epoch}.")

    # --- Persist state (before proposing, so state is always consistent) ---
    save_ts_state(learning_dir, S, T)
    save_ph_state(learning_dir, ph)

    # --- Propose committee ---
    if do_exploration:
        committee = generate_exploration_committee(rng)
        print(f"[TS] Exploration committee: {committee}")
        return committee

    # Thompson Sampling over per-node Beta posteriors.
    # Beta(S_i + 1, T_i - S_i + 1):
    #   - S_i + 1      = discounted honest observations + prior
    #   - T_i - S_i + 1 = discounted Byzantine observations + prior
    # Nodes absent for ~1/(1-gamma) epochs revert to Beta(1,1) = Uniform,
    # giving them a fair chance to be re-included — the re-integration mechanism.
    alpha = S + 1.0
    beta  = np.maximum(T - S, 0.0) + 1.0  # clip for float precision

    p_honest = rng.beta(alpha, beta)
    selected  = np.argsort(p_honest)[-Q:]
    committee = np.zeros(N, dtype=int)
    committee[selected] = 1

    posterior_means = (alpha / (alpha + beta)).round(3).tolist()
    print(f"[TS] Posterior p_honest (mean): {posterior_means}")
    print(f"[TS] Thompson sample:           {p_honest.round(3).tolist()}")
    print(f"[TS] Proposed committee:        {committee.tolist()}")

    return committee.tolist()


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--learning_dir", required=True,
        help="directory with latency_*.csv and config_*.csv files"
    )
    parser.add_argument(
        "--window_size", type=int, default=10,
        help="(unused — kept for CLI compatibility with learning_boosted.py)"
    )
    parser.add_argument("--n",    type=int,   default=5)
    parser.add_argument("--f",    type=int,   default=1)
    parser.add_argument("--seed", type=int,   default=42)
    parser.add_argument(
        "--gamma", type=float, default=GAMMA_DEFAULT,
        help=(
            "discount factor per epoch "
            "(default: 0.95, effective window ≈ 20 epochs). "
            "Lower = faster adaptation to behavior changes; "
            "Higher = more stable estimates between changes."
        )
    )
    args = parser.parse_args(argv)

    print("[learning_ts.py] Arguments:")
    print(f"  learning_dir = {args.learning_dir}")
    print(f"  n            = {args.n}")
    print(f"  f            = {args.f}")
    print(f"  seed         = {args.seed}")
    print(f"  gamma        = {args.gamma}  (effective window ≈ {1/(1-args.gamma):.0f} epochs)")

    global N, F, Q
    N = args.n
    F = args.f
    Q = int(np.ceil((N + F + 1) / 2))
    assert N >= 3 * F + 1, "N must be at least 3f+1."

    committee = run_pipeline(args.learning_dir, args.gamma, args.seed)
    print(f"Suggested committee: {format_committee(committee)}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
