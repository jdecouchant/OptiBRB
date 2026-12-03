import argparse
import sys
import os
import csv
import hashlib
import time

import numpy as np
import xgboost as xgb

from learning.utils import _parse_bool, getObservations, getEpochFiles, getBehaviorObservationsForProcess, aggregateScoresForTarget, updateDriftDetector, buildTrainingData, setup, committeeGenerator, record_actual_latencies
from learning.constants import *
from learning.entity import LearningArguments, Committee, PerformanceObservation
from collections import defaultdict

INCREMENTAL_STATE_FILE = "incremental_state.npz"

# ---------------------------------------------------------------------------
# Dispute control (OPTIBRB_DISPUTE=1). Observer o disputes target t when o
# expected ECHO/Q-ECHO/READY messages from t (given the delivered broadcasts'
# committees) that never arrived by the end of the epoch. A correct process
# eventually sends every message it owes (recovery always completes its
# quorums), so in timely executions a dispute involves at least one Byzantine
# process. Rules: (1) pairing: never put t upstream of o (t in S_send while o
# in S_echo, or t in S_echo while o in S_qecho); (2) exclusion: a process in
# disputes with more than f distinct partners is Byzantine and excluded.
# Disputes are permanent.
# ---------------------------------------------------------------------------
DISPUTE_ENABLED   = os.environ.get("OPTIBRB_DISPUTE", "0") == "1"
DISPUTE_MIN_MISS  = int(os.environ.get("OPTIBRB_DISPUTE_MIN_MISS", "3"))
# 2026-12-03: correct pairs miss 2.4-5.6% of expected messages (in flight at
# the epoch end, and timeout-path deliveries); 20% separates them from withholding.
DISPUTE_MIN_FRAC  = float(os.environ.get("OPTIBRB_DISPUTE_MIN_FRAC", "0.2"))
DISPUTE_FILE      = "disputes.npy"
# Expiry with exponential back-off (0 = disputes are permanent): the k-th
# episode of a pair lasts EXPIRY * 2**(k-1) epochs. Spurious disputes from an
# asynchronous period lapse; a repeat withholder is re-disputed one epoch after
# each lapse, and its lapses become exponentially rarer.
DISPUTE_EXPIRY    = int(os.environ.get("OPTIBRB_DISPUTE_EXPIRY", "0"))
DISPUTE_HIST_FILE = "dispute_history.npz"


def load_dispute_history(learning_dir: str, n: int):
    path = os.path.join(learning_dir, DISPUTE_HIST_FILE)
    if os.path.exists(path):
        d = np.load(path)
        if d["last"].shape == (n, n):
            return d["last"].copy(), d["count"].copy()
    return np.full((n, n), -10**6, dtype=np.int64), np.zeros((n, n), dtype=np.int64)


def active_disputes(last: np.ndarray, count: np.ndarray, epoch: int) -> np.ndarray:
    if DISPUTE_EXPIRY <= 0:
        return (count > 0).astype(np.int8)
    span = DISPUTE_EXPIRY * (2 ** np.maximum(count - 1, 0))
    return ((count > 0) & (epoch - last < span)).astype(np.int8)


def load_disputes(learning_dir: str, n: int) -> np.ndarray:
    path = os.path.join(learning_dir, DISPUTE_FILE)
    if os.path.exists(path):
        d = np.load(path)
        if d.shape == (n, n):
            return d
    return np.zeros((n, n), dtype=np.int8)


_HIST = None   # (last, count) when expiry is enabled; set in main()


def update_disputes(disputes: np.ndarray, epoch_files, learning_args) -> np.ndarray:
    """Add the disputes found in the given epochs' reports (all observers)."""
    from learning.utils import parse_behavior_observations
    obs = parse_behavior_observations(epoch_files, {}, learning_args)
    log_path = os.path.join(learning_args.learning_dir, "disputes.log")
    with open(log_path, "a") as log:
        for epoch in sorted(obs):
            for o, per_t in obs[epoch].items():
                for t, m in per_t.items():
                    exp = sum(m.get(k + "_expected", 0) or 0 for k in ("echo", "q_echo", "ready"))
                    act = sum(m.get(k + "_actual", 0) or 0 for k in ("echo", "q_echo", "ready"))
                    if exp != exp or act != act:   # NaN
                        continue
                    miss = exp - act
                    if exp > 0 and miss >= DISPUTE_MIN_MISS and miss / exp >= DISPUTE_MIN_FRAC:
                        log.write(f"epoch={epoch} observer={o} target={t} missing={int(miss)} expected={int(exp)}"
                                  f"{' NEW' if not disputes[o, t] else ''}\n")
                        disputes[o, t] = 1
                        if _HIST is not None:
                            last, count = _HIST
                            if not active_disputes(last, count, epoch)[o, t]:
                                count[o, t] += 1        # new episode
                            last[o, t] = epoch
    return disputes


def dispute_partners(disputes: np.ndarray) -> np.ndarray:
    sym = (disputes + disputes.T) > 0
    return sym.sum(axis=1)


def load_incremental_state(learning_dir: str, n: int):
    """Load persisted alpha/beta/latency_scores/eligible from a previous run.

    Returns (alpha, beta, latency_scores, eligible, last_epoch) or None if no
    valid state exists (first run, state was deleted/corrupted, or predates
    the eligible-matrix field).

    alpha, beta, latency_scores, eligible are (n, n) arrays — one row per process.
    """
    path = os.path.join(learning_dir, INCREMENTAL_STATE_FILE)
    if not os.path.exists(path):
        return None
    try:
        data = np.load(path)
        alpha          = data["alpha"]
        beta           = data["beta"]
        latency_scores = data["latency_scores"]
        eligible       = data["eligible"]
        last_epoch     = int(data["last_processed_epoch"])
        if alpha.shape != (n, n) or beta.shape != (n, n) or latency_scores.shape != (n, n) or eligible.shape != (n, n):
            print(
                f"[incremental] state shape {alpha.shape} but expected ({n},{n}); starting fresh",
                file=sys.stderr,
            )
            return None
        return alpha, beta, latency_scores, eligible, last_epoch
    except Exception as e:
        print(f"[incremental] could not load state ({e}); starting fresh", file=sys.stderr)
        return None


def save_incremental_state(learning_dir: str, alpha: np.ndarray, beta: np.ndarray, latency_scores: np.ndarray, eligible: np.ndarray, epoch: int) -> None:
    path     = os.path.join(learning_dir, INCREMENTAL_STATE_FILE)
    tmp_base = os.path.join(learning_dir, "incremental_state.tmp")
    # np.savez appends .npz when the name doesn't end with it, so write to
    # tmp_base (no extension) and then rename tmp_base.npz → path.
    np.savez(tmp_base, alpha=alpha, beta=beta, latency_scores=latency_scores,
             eligible=eligible, last_processed_epoch=np.array(epoch))
    os.replace(tmp_base + ".npz", path)


def computeEpochLatencyReferences(epoch_data: dict[int, dict[int, dict[str, float]]], n: int, f: int) -> dict[str, float | None]:
    keys = ["avg_echo_latency", "avg_q_echo_latency", "avg_ready_latency"]
    buckets: dict[str, list[float]] = {k: [] for k in keys}

    for observer in range(n):
        if not epoch_data.get(observer):
            continue
        for target in range(n):
            if observer == target:
                continue
            obs = epoch_data[observer].get(target, {})
            for k in keys:
                v = obs.get(k)
                if v is not None:
                    buckets[k].append(float(v))

    refs: dict[str, float | None] = {}
    for k, vals in buckets.items():
        if not vals:
            refs[k] = None
            continue

        if len(vals) < 2 * f + 1:
            refs[k] = None
            continue
    
        arr = np.array(sorted(vals))
        trimmed = arr[f:(len(arr) - f)]
        refs[k] = float(np.median(trimmed))

    return refs


def computeLatencyScore(obs: dict, latency_refs: dict[str, float | None]) -> float | None:
    # Each tuple: (latency_key, expected_count_key, reference_latency)
    # The expected_count_key is the number of times the observer expected this node to
    # send in this phase. If the count is > 0 but no latency was measured, the node was
    # assigned to the committee but sent nothing — worst possible score (0.0).
    pairs = [
        ("avg_echo_latency",   "echo_expected",   latency_refs.get("avg_echo_latency")),
        ("avg_q_echo_latency", "q_echo_expected", latency_refs.get("avg_q_echo_latency")),
        ("avg_ready_latency",  "ready_expected",  latency_refs.get("avg_ready_latency")),
    ]
    sub_scores: list[float] = []
    for latency_key, expected_key, ref in pairs:
        v = obs.get(latency_key)
        expected = obs.get(expected_key) or 0
        if v is None:
            if expected > 0:
                sub_scores.append(0.0)
            continue
        if ref is None or ref <= 0:
            continue
        if v <= ref:
            sub_scores.append(1.0)
        else:
            # Two-regime (epsilon-insensitive-style) decay: gentle within the
            # tolerance band around ref (absorbs ordinary jitter for honest,
            # fast processes), then a steeper drop-off beyond it so a
            # persistently slow process (e.g. byzantine-induced delay) gets
            # driven toward 0 instead of settling at a middling score that's
            # still frequently selected.
            tau_gentle = ref * LATENCY_TAU_GENTLE_FACTOR
            breakpoint_v = ref * (1.0 + LATENCY_TOLERANCE_FACTOR)
            if v <= breakpoint_v:
                sub_scores.append(float(np.exp(-(v - ref) / tau_gentle)))
            else:
                tau_aggressive = ref * LATENCY_TAU_AGGRESSIVE_FACTOR
                score_at_breakpoint = np.exp(-(breakpoint_v - ref) / tau_gentle)
                sub_scores.append(float(score_at_breakpoint * np.exp(-(v - breakpoint_v) / tau_aggressive)))

    if not sub_scores:
        return None
    return float(np.mean(sub_scores))


def computeScoreFromObservation(epoch_data: dict[int, dict[int, dict[str, list]]], target: int, observer: int, is_latest_epoch: bool) -> float | None:
    obs = epoch_data[observer][target]
    echo_expected = obs.get("echo_expected") if obs.get("echo_expected") is not None else 0
    echo_actual = obs.get("echo_actual") if obs.get("echo_actual") is not None else 0

    q_echo_expected = obs.get("q_echo_expected") if obs.get("q_echo_expected") is not None else 0
    q_echo_actual = obs.get("q_echo_actual") if obs.get("q_echo_actual") is not None else 0

    ready_expected = obs.get("ready_expected") if obs.get("ready_expected") is not None else 0
    ready_actual = obs.get("ready_actual") if obs.get("ready_actual") is not None else 0

    wrong_content = obs.get("wrong_content") if obs.get("wrong_content") is not None else 0

    actual_content = echo_actual + q_echo_actual + ready_actual
    expected_content = echo_expected + q_echo_expected + ready_expected

    if expected_content == 0:
        return None

    participation_score = max(0, actual_content / expected_content)
    wrong_content_score = 0 if wrong_content > 0 else 1.0
    score = wrong_content_score * participation_score

    return score


def updateLatencyScore(learning_args: LearningArguments, behavior_observations: dict[int, dict[int, dict[int, dict[str, float]]]], initial_scores: np.ndarray | None = None) -> tuple[np.ndarray, np.ndarray]:
    """Return (normalized_scores, raw_scores).

    normalized_scores is suitable for use in committee selection.
    raw_scores is the un-normalized EMA accumulator to persist for the next run.

    When initial_scores is provided (incremental mode) all epochs in
    behavior_observations are applied on top of it.  When absent (fresh run)
    only the last window_size epochs are used, starting from ones.
    """
    if initial_scores is not None:
        scores = initial_scores.copy()
        effective_epochs = sorted(behavior_observations.keys())
    else:
        scores = np.ones(learning_args.n, dtype=float)
        sorted_behavior_observations_keys = sorted(behavior_observations.keys())
        effective_epochs = sorted_behavior_observations_keys[-learning_args.window_size:]

    latest_epoch = effective_epochs[-1] if effective_epochs else 0

    for epoch in effective_epochs:
        epoch_data = behavior_observations[epoch]
        if not epoch_data:
            continue

        latency_refs_for_epoch = computeEpochLatencyReferences(epoch_data, learning_args.n, learning_args.f)
        for target in range(learning_args.n):
            target_latency_scores_per_observer = []
            for observer in range(learning_args.n):
                if target == observer:
                    continue

                if not epoch_data.get(observer) or not epoch_data[observer].get(target):
                    continue

                latency_score = computeLatencyScore(epoch_data[observer][target], latency_refs_for_epoch)
                if latency_score is None:
                    continue
                target_latency_scores_per_observer.append(latency_score)

            if len(target_latency_scores_per_observer) < 2 * learning_args.f + 1:
                scores[target] *= LAMBDA_IDLE
                continue

            trimmed_target_latency_scores_per_observer = sorted(target_latency_scores_per_observer)[learning_args.f:len(target_latency_scores_per_observer) - learning_args.f]
            median = float(np.median(trimmed_target_latency_scores_per_observer))
            scores[target] = LAMBDA_DECAY * scores[target] + median

    raw_scores = scores.copy()

    max_score = scores.max()
    if max_score > 0:
        scores = scores / max_score

    # print("[LatencyScore] Final normalized latency scores per process:")
    # for i, s in enumerate(scores):
    #     print(f"  node-{i}: {s:.4f}")

    return scores, raw_scores


def updateReputation(learning_args: LearningArguments, behavior_observations: dict[int, dict[int, dict[int, dict[str, float]]]], initial_alpha: np.ndarray | None = None, initial_beta: np.ndarray | None = None) -> (np.ndarray, np.ndarray):
    if initial_alpha is not None and initial_beta is not None:
        alpha = initial_alpha.copy()
        beta  = initial_beta.copy()
    else:
        alpha = np.ones(learning_args.n, dtype=float)
        beta  = np.ones(learning_args.n, dtype=float)

    sorted_behavior_observations_keys = sorted(behavior_observations.keys())
    latest_epoch = sorted_behavior_observations_keys[-1]

    for epoch in sorted_behavior_observations_keys:
        epoch_data = behavior_observations[epoch]
        if not epoch_data:
            continue

        previous_reputation = alpha / (alpha + beta)

        for target in range(learning_args.n):
            target_scores_per_observer = []
            for observer in range(learning_args.n):
                if observer == target:
                    continue
                if not epoch_data.get(observer) or not epoch_data[observer].get(target):
                    continue

                score = computeScoreFromObservation(epoch_data, target, observer, epoch == latest_epoch)
                if score is None:
                    continue

                target_scores_per_observer.append((observer, score))

            aggregated_score = aggregateScoresForTarget(target_scores_per_observer, previous_reputation, learning_args)
            if aggregated_score is None:
                if epoch == latest_epoch:
                    print(f"[INFO] Epoch {epoch}, target {target}: No usable evidence for reputation update. Widen uncertainty.")

                alpha[target] *= LAMBDA_IDLE
                beta[target] *= LAMBDA_IDLE
                continue

            alpha[target] = LAMBDA_DECAY * alpha[target] + aggregated_score
            beta[target] = LAMBDA_DECAY * beta[target] + (1 - aggregated_score)

    trust = alpha / (alpha + beta)
    if learning_args.learning_dir:
        trust_scores_path = os.path.join(learning_args.learning_dir, "trust_scores.csv")
        write_header = not os.path.exists(trust_scores_path)
        with open(trust_scores_path, "a", newline="") as fh:
            w = csv.writer(fh)
            if write_header:
                w.writerow(["epoch"] + [f"node_{i}" for i in range(learning_args.n)])
            w.writerow([latest_epoch] + [f"{float(x):.3f}" for x in trust.tolist()])

    return alpha, beta


def updatePerformanceModel(learning_args: LearningArguments, performance_observations: dict[int, dict[int, list[PerformanceObservation]]]) -> dict[int, xgb.XGBRegressor]:
    '''
    Train one model for each process based on the data from that process.
    '''
    all_epochs = sorted(performance_observations.keys())
    current_epoch = all_epochs[-1] if all_epochs else 0

    if learning_args.drift_detection:
        record_actual_latencies(learning_args.learning_dir, performance_observations, learning_args.n)

        unprocessed_epochs = [e for e in all_epochs if e not in learning_args.drift_state.processed_epochs]
        if unprocessed_epochs:
            updateDriftDetector(learning_args.drift_state, unprocessed_epochs, learning_args)

        learning_args.drift_state.save(learning_args.drift_state_path)

    model_per_observer = defaultdict(xgb.XGBRegressor)

    for observer in range(learning_args.n):
        effective_window = learning_args.window_size
        if learning_args.drift_detection:
            last_drift = learning_args.drift_state.last_drift_epoch_per_process.get(observer, -1)
            if last_drift >= 0:
                elapsed = current_epoch - last_drift + 1
                effective_window = min(elapsed, learning_args.window_size)
            else:
                effective_window = learning_args.window_size

        epochs_for_observer = all_epochs[-effective_window:]

        X_rows = []
        y_values = []
        for epoch in epochs_for_observer:
            X_curr, y_curr = buildTrainingData(performance_observations[epoch][observer], learning_args)
            X_rows.extend(X_curr)
            y_values.extend(y_curr)

        if not X_rows:
            print(f"For observer {observer}, no training data for XGBoost were found. Investigate.")
            continue

        X = np.array(X_rows, dtype=float)
        y = np.array(y_values)

        # During experiments, we saw that XGBoost started predicted negative latencies (even though training data was positive)
        # Solution - https://datascience.stackexchange.com/questions/82851/negative-values-in-xgboost-regression#:~:text=Would%20mapping%20positive,rather%20than%20numerically
        y = np.log(y + 1)

        model = xgb.XGBRegressor(n_estimators=500, max_depth=3, learning_rate=0.03)
        model.fit(X, y)
        model_per_observer[observer] = model

    return model_per_observer


def make_custom_rng(process: int, current_epoch: int, seed: int):
    h = hashlib.sha256(f"{process}:{current_epoch}:{seed}".encode()).digest()
    seed = int.from_bytes(h[:8], "big")
    return np.random.default_rng(seed)



def getNextCommittees(
    alpha: np.ndarray,
    beta: np.ndarray,
    performance_model_per_process,
    learning_args: LearningArguments,
    current_epoch: int,
    updated_latency_scores_per_process: np.ndarray,
    previous_eligible: np.ndarray,
    disputes: np.ndarray | None = None,
) -> tuple[dict[int, tuple[list, list, list]], np.ndarray]:
    """Generate committees for each process using that process's own reputation row.

    alpha, beta, updated_latency_scores_per_process, previous_eligible are all
    (n, n) arrays; row i holds the reputation/latency/eligibility scores as
    seen by process i.

    Eligibility uses hysteresis: a currently-eligible target only drops out
    once its score falls below REPUTATION_EXCLUSION_THRESHOLD, while a
    currently-ineligible target must climb back above the higher
    REPUTATION_REENTRY_THRESHOLD to re-enter. This prevents a target whose
    mu_times_latency sits near the boundary from flapping in and out of
    committees every epoch on single-epoch noise.

    Returns (committees_per_process, updated_eligible) so the caller can
    persist updated_eligible as next epoch's previous_eligible.
    """
    committees_per_process = {}
    n = learning_args.n
    f = learning_args.f

    s_send_opt_size   = int(np.ceil((n + f + 1) / 2))
    s_echo_opt_size   = f + 1
    s_q_echo_opt_size = 2 * f + 1

    updated_eligible = np.ones((n, n), dtype=float)

    for process in range(n):
        alpha_p         = alpha[process]
        beta_p          = beta[process]
        latency_scores_p = updated_latency_scores_per_process[process]
        was_eligible_p   = previous_eligible[process].astype(bool)

        mu = alpha_p / (alpha_p + beta_p)
        mu_times_latency = mu * latency_scores_p

        if current_epoch >= learning_args.bootstrapping_threshold:
            stays_eligible  = mu_times_latency >= REPUTATION_EXCLUSION_THRESHOLD
            regains_eligible = mu_times_latency >= REPUTATION_REENTRY_THRESHOLD
            eligible = np.where(was_eligible_p, stays_eligible, regains_eligible).astype(float)

            # Epsilon exploration: with small probability, lift the eligibility
            # gate on an excluded node so it gets assigned to committees again
            # and re-measured. Nodes we have no recent data on drift toward wide
            # uncertainty (idle-decay of alpha/beta) and are naturally favored
            # once un-gated (Thompson sampling + the deficit-based quota), so a
            # uniform coin per node is enough — no staleness bookkeeping needed.
            # A dedicated rng stream keeps this independent of the committee
            # sampling rng created below.
            # if learning_args.exploration_prob > 0:
            #     explore_rng = make_custom_rng(process, current_epoch, learning_args.seed + EXPLORATION_SEED_OFFSET)
            #     explore = (explore_rng.random(n) < learning_args.exploration_prob).astype(float)
            #     eligible = np.maximum(eligible, explore)

            if eligible.sum() < n - f:
                eligible = np.ones(n)
        else:
            eligible = np.ones(n)

        if disputes is not None:
            over = dispute_partners(disputes) > f
            if over.any():
                cand = np.where(over, 0.0, eligible)
                if cand.sum() >= n - f:
                    eligible = cand

        updated_eligible[process] = eligible
        n_eligible = int(eligible.sum())
        target_send  = (NUM_PHASE_COMMITTEES * s_send_opt_size  / n_eligible) * eligible
        target_echo  = (NUM_PHASE_COMMITTEES * s_echo_opt_size  / n_eligible) * eligible
        target_qecho = (NUM_PHASE_COMMITTEES * s_q_echo_opt_size / n_eligible) * eligible

        rng = make_custom_rng(process, current_epoch, learning_args.seed)

        pool_send_counts  = np.zeros(n, dtype=float)
        pool_echo_counts  = np.zeros(n, dtype=float)
        pool_qecho_counts = np.zeros(n, dtype=float)

        send_pairs, echo_pairs, qecho_pairs = [], [], []
        for _ in range(NUM_PHASE_COMMITTEES):
            theta_hat = rng.beta(alpha_p, beta_p)
            base = theta_hat * latency_scores_p

            combined_send  = base * np.maximum(target_send  - pool_send_counts,  0.0)
            combined_echo  = base * np.maximum(target_echo  - pool_echo_counts,  0.0)
            combined_qecho = base * np.maximum(target_qecho - pool_qecho_counts, 0.0)

            if disputes is None or not disputes.any():
                s_send_opt,   s_send_rec   = committeeGenerator(combined_send,  rng, learning_args, s_send_opt_size)
                s_echo_opt,   s_echo_rec   = committeeGenerator(combined_echo,  rng, learning_args, s_echo_opt_size)
                s_q_echo_opt, s_q_echo_rec = committeeGenerator(combined_qecho, rng, learning_args, s_q_echo_opt_size)
            else:
                # Draw S_echo, then forbid S_send members that an S_echo member
                # disputes and S_qecho members that dispute an S_echo member.
                # The quota-deficit weights can be zero for many processes, so
                # fall back to the eligibility mask when the masked deficit
                # weights cannot fill a committee; retry S_echo if even that fails.
                base_send, base_qecho = base * eligible, base * eligible
                for _attempt in range(30):
                    s_echo_opt, s_echo_rec = committeeGenerator(combined_echo, rng, learning_args, s_echo_opt_size)
                    echo_members = [i for i in range(n) if (int(s_echo_opt) >> (63 - i)) & 1]
                    bad_send  = disputes[echo_members, :].any(axis=0)
                    bad_qecho = disputes[:, echo_members].any(axis=1)
                    # READY goes to all, so a disputed (accused) process in
                    # S_qecho could still starve its accusers of READY: keep
                    # accused processes out of S_qecho when enough remain.
                    accused = disputes.any(axis=0)
                    if ((~(bad_qecho | accused)) & (eligible > 0)).sum() >= s_q_echo_opt_size:
                        bad_qecho = bad_qecho | accused
                    w_send  = np.where(bad_send,  0.0, combined_send)
                    w_qecho = np.where(bad_qecho, 0.0, combined_qecho)
                    if (w_send > 0).sum() < s_send_opt_size:
                        w_send = np.where(bad_send, 0.0, base_send)
                    if (w_qecho > 0).sum() < s_q_echo_opt_size:
                        w_qecho = np.where(bad_qecho, 0.0, base_qecho)
                    if (w_send > 0).sum() >= s_send_opt_size and (w_qecho > 0).sum() >= s_q_echo_opt_size:
                        break
                else:
                    w_send, w_qecho = combined_send, combined_qecho   # infeasible: drop pairing
                s_send_opt,   s_send_rec   = committeeGenerator(w_send,  rng, learning_args, s_send_opt_size)
                s_q_echo_opt, s_q_echo_rec = committeeGenerator(w_qecho, rng, learning_args, s_q_echo_opt_size)

            for i in range(n):
                if (np.uint64(s_send_opt)   >> np.uint64(63 - i)) & np.uint64(1):
                    pool_send_counts[i]  += 1
                if (np.uint64(s_echo_opt)   >> np.uint64(63 - i)) & np.uint64(1):
                    pool_echo_counts[i]  += 1
                if (np.uint64(s_q_echo_opt) >> np.uint64(63 - i)) & np.uint64(1):
                    pool_qecho_counts[i] += 1

            send_pairs.append((s_send_opt, s_send_rec))
            echo_pairs.append((s_echo_opt, s_echo_rec))
            qecho_pairs.append((s_q_echo_opt, s_q_echo_rec))

        committees_per_process[process] = (send_pairs, echo_pairs, qecho_pairs)

    return committees_per_process, updated_eligible


def writeCommitteeFiles(
    committees_per_process: dict[int, tuple[list, list, list]],
    committee_dir: str,
    n: int,
    first_epoch: bool = False,
) -> None:
    os.makedirs(committee_dir, exist_ok=True)
    file_mode = "w" if first_epoch else "a"

    for process in range(n):
        send_pairs, echo_pairs, qecho_pairs = committees_per_process[process]
        idx = str(process)

        for fname, pairs in [
            (f"send_p_{idx}.txt",  send_pairs),
            (f"echo_p_{idx}.txt",  echo_pairs),
            (f"qecho_p_{idx}.txt", qecho_pairs),
        ]:
            with open(os.path.join(committee_dir, fname), file_mode) as fh:
                for opt, rec in pairs:
                    fh.write(f"{opt:064b},{rec:064b}\n")

        s_send_opt, s_send_rec = send_pairs[0]
        s_echo_opt, s_echo_rec = echo_pairs[0]
        s_q_echo_opt, s_q_echo_rec = qecho_pairs[0]
        rep = Committee(s_send_opt, s_send_rec, s_echo_opt, s_echo_rec, s_q_echo_opt, s_q_echo_rec)
        with open(os.path.join(committee_dir, f"committees_p_{idx}.txt"), file_mode) as fh:
            fh.write(str(rep) + "\n")


def main(argv: list[str]) -> int:
    t_start = time.perf_counter()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--learning_dir", required=True, help="directory with latency_*.csv and config_*.csv")
    parser.add_argument("--committee_dir", required=True, help="directory to write per-process committee pool files")
    parser.add_argument("--window_size", type=int, default=10)
    parser.add_argument("--n", type=int, default=5)
    parser.add_argument("--f", type=int, default=1)
    parser.add_argument("--seed", type=int, default=42, help="seed for the numpy RNG")
    parser.add_argument("--drift_detection", type=_parse_bool, default=False)
    parser.add_argument("--bootstrapping_threshold", type=int, default=5,
                        help="epoch at which the reputation eligibility filter activates (default: 5)")
    parser.add_argument("--exploration_prob", type=float, default=0.03,
                        help="per-node probability of lifting the eligibility gate on an excluded "
                             "process each epoch, so it is re-measured (default: 0.03; 0 disables)")
    parser.add_argument("--first_epoch", action="store_true", help="generate epoch-0 committees without any observation data")
    parser.add_argument("--initial_reputation", type=str, default="",
                        help="comma-separated reputation scores (0.0-1.0) for each process; used with --first_epoch "
                             "to seed alpha/beta instead of uniform priors")
    parser.add_argument("--reputation_concentration", type=float, default=10.0,
                        help="concentration K for converting reputation scores to alpha/beta: "
                             "alpha=1+K*score, beta=1+K*(1-score) (default: 10)")
    args = parser.parse_args(argv)

    assert args.n >= 3 * args.f + 1, "N needs to be at least 3f+1. Failing."

    learning_args = setup(args)

    if args.first_epoch:
        if args.initial_reputation:
            scores = [float(x) for x in args.initial_reputation.split(",")]
            if len(scores) != args.n:
                print(f"ERROR: --initial_reputation has {len(scores)} values but --n={args.n}", file=sys.stderr)
                return 1
            scores = np.clip(np.array(scores, dtype=float), 0.0, 1.0)
            K = args.reputation_concentration
            row_alpha = 1.0 + K * scores
            row_beta  = 1.0 + K * (1.0 - scores)
            row_latency = scores.copy()
            print(f"[first_epoch] Seeded reputation from --initial_reputation (concentration={K}):")
            for i, (a, b, s) in enumerate(zip(row_alpha, row_beta, scores)):
                print(f"  node-{i}: score={s:.3f}  alpha={a:.2f}  beta={b:.2f}  mu={a/(a+b):.3f}")
            # Broadcast identical row to every process (all processes start with the same prior).
            alpha_matrix         = np.tile(row_alpha,   (args.n, 1))
            beta_matrix          = np.tile(row_beta,    (args.n, 1))
            latency_score_matrix = np.tile(row_latency, (args.n, 1))
            # Pass bootstrapping_threshold as the epoch so the eligibility filter is active immediately.
            initial_eligible = np.ones((args.n, args.n), dtype=float)
            next_committees_per_process, updated_eligible = getNextCommittees(
                alpha_matrix, beta_matrix, None, learning_args, args.bootstrapping_threshold,
                latency_score_matrix, initial_eligible,
            )
            writeCommitteeFiles(next_committees_per_process, args.committee_dir, args.n, first_epoch=True)
            save_incremental_state(args.learning_dir, alpha_matrix, beta_matrix, latency_score_matrix, updated_eligible, -1)
            print(f"[first_epoch] Saved seeded incremental state (last_processed_epoch=-1).")
        else:
            uniform_row    = np.ones(args.n, dtype=float)
            uniform_matrix = np.tile(uniform_row, (args.n, 1))
            initial_eligible = np.ones((args.n, args.n), dtype=float)
            next_committees_per_process, _ = getNextCommittees(
                uniform_matrix, uniform_matrix, None, learning_args, 0, uniform_matrix, initial_eligible,
            )
            writeCommitteeFiles(next_committees_per_process, args.committee_dir, args.n, first_epoch=True)
        elapsed = time.perf_counter() - t_start
        print(f"[Timing] Script completed in {elapsed:.3f}s")
        return 0

    # Load persisted state from the previous run (if available) so we only
    # read / process the new epoch's files rather than all history.
    incremental = load_incremental_state(args.learning_dir, args.n)
    if incremental is not None:
        saved_alpha, saved_beta, saved_latency_scores, saved_eligible, last_epoch = incremental
        min_epoch = last_epoch + 1
        print(f"[incremental] resuming from epoch {last_epoch}; loading epoch(s) >= {min_epoch}")
    else:
        saved_alpha = saved_beta = saved_latency_scores = saved_eligible = None
        min_epoch = 0
        print("[incremental] no prior state found; processing all epochs")

    current_epoch, epoch_files, performance_observations = getEpochFiles(learning_args, min_epoch=min_epoch)

    # Per-process reputation and latency update: each process i uses its own
    # deterministic observer selection, seeded by i.
    updated_alpha_rows         = []
    raw_latency_rows           = []
    updated_latency_score_rows = []
    updated_beta_rows          = []

    for process_id in range(args.n):
        behavior_observations_i, selected_map_i = getBehaviorObservationsForProcess(
            epoch_files, learning_args, process_id, current_epoch,
        )

        selected_for_current = selected_map_i.get(current_epoch, {})
        selected_str = " ".join(
            f"t{t}:[{','.join(str(o) for o in obs)}]" for t, obs in sorted(selected_for_current.items())
        )
        print(f"[per-process] process-{process_id}: observers per target for epoch {current_epoch}: {selected_str}")

        init_alpha_i   = saved_alpha[process_id]         if saved_alpha         is not None else None
        init_beta_i    = saved_beta[process_id]          if saved_beta          is not None else None
        init_latency_i = saved_latency_scores[process_id] if saved_latency_scores is not None else None

        alpha_i, beta_i = updateReputation(
            learning_args, behavior_observations_i,
            initial_alpha=init_alpha_i, initial_beta=init_beta_i,
        )

        latency_scores_i, raw_latency_i = updateLatencyScore(
            learning_args, behavior_observations_i, initial_scores=init_latency_i,
        )

        updated_alpha_rows.append(alpha_i)
        updated_beta_rows.append(beta_i)
        updated_latency_score_rows.append(latency_scores_i)
        raw_latency_rows.append(raw_latency_i)

    updated_alpha         = np.array(updated_alpha_rows)          # (n, n)
    updated_beta          = np.array(updated_beta_rows)           # (n, n)
    updated_latency_scores = np.array(updated_latency_score_rows) # (n, n)
    raw_latency_scores    = np.array(raw_latency_rows)            # (n, n)

    # Cross-process summary: how each process sees every node.
    mu_matrix = updated_alpha / (updated_alpha + updated_beta)
    node_header = "  ".join(f"node-{j:>2}" for j in range(args.n))
    print(f"\n[summary] Reputation (mu) matrix [row=observer, col=target] at epoch {current_epoch}:")
    print(f"          {node_header}")
    for i in range(args.n):
        row_str = "  ".join(f"{mu_matrix[i, j]:7.4f}" for j in range(args.n))
        print(f"  proc-{i}: {row_str}")
    print(f"\n[summary] Latency score matrix [row=observer, col=target] at epoch {current_epoch}:")
    print(f"          {node_header}")
    for i in range(args.n):
        row_str = "  ".join(f"{updated_latency_scores[i, j]:7.4f}" for j in range(args.n))
        print(f"  proc-{i}: {row_str}")

    updated_performance_model_per_process = None
    # updated_performance_model_per_process = updatePerformanceModel(learning_args, performance_observations)

    previous_eligible = saved_eligible if saved_eligible is not None else np.ones((args.n, args.n), dtype=float)

    disputes = None
    if DISPUTE_ENABLED:
        global _HIST
        if DISPUTE_EXPIRY > 0:
            _HIST = load_dispute_history(args.learning_dir, args.n)
        disputes = update_disputes(load_disputes(args.learning_dir, args.n), epoch_files, learning_args)
        np.save(os.path.join(args.learning_dir, DISPUTE_FILE), disputes)
        if DISPUTE_EXPIRY > 0:
            last, count = _HIST
            np.savez(os.path.join(args.learning_dir, DISPUTE_HIST_FILE), last=last, count=count)
            disputes = active_disputes(last, count, current_epoch)
        partners = dispute_partners(disputes)
        print(f"[dispute] epoch {current_epoch}: pairs={int(disputes.sum())} partners={partners.tolist()} "
              f"excluded={[i for i in range(args.n) if partners[i] > args.f]}")

    next_committees_per_process, updated_eligible = getNextCommittees(
        updated_alpha, updated_beta, updated_performance_model_per_process,
        learning_args, current_epoch, updated_latency_scores, previous_eligible,
        disputes=disputes,
    )

    writeCommitteeFiles(next_committees_per_process, args.committee_dir, args.n)

    save_incremental_state(args.learning_dir, updated_alpha, updated_beta, raw_latency_scores, updated_eligible, current_epoch)
    print(f"[incremental] saved state for epoch {current_epoch}")

    elapsed = time.perf_counter() - t_start
    print(f"[Timing] Script completed in {elapsed:.3f}s")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
