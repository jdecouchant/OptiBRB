import argparse
import sys
import os
import csv
import hashlib

import numpy as np
import xgboost as xgb

from learning.utils import _parse_bool, getObservations, aggregateScoresForTarget, updateDriftDetector, buildTrainingData, setup, committeeGenerator, load_committee_counts, save_committee_counts, update_committee_counts, record_actual_latencies, upsert_predicted_latency_ms
from learning.constants import *
from learning.entity import LearningArguments, Committee, PerformanceObservation
from collections import defaultdict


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


def computeLatencyScore(obs: dict, latency_refs: dict[str, float | None]) -> float:
    pairs = [
        ("avg_echo_latency",   latency_refs.get("avg_echo_latency")),
        ("avg_q_echo_latency", latency_refs.get("avg_q_echo_latency")),
        ("avg_ready_latency",  latency_refs.get("avg_ready_latency")),
    ]
    sub_scores: list[float] = []
    for key, ref in pairs:
        v = obs.get(key)
        if v is None or ref is None or ref <= 0:
            continue
        if v <= ref:
            sub_scores.append(1.0)
        else:
            tau = ref * LATENCY_TAU_FACTOR
            sub_scores.append(float(np.exp(-(v - ref) / tau)))

    return float(np.mean(sub_scores)) if sub_scores else 1.0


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

    # if is_latest_epoch:
    #     print(f"Target: {target}, Observer: {observer}, Wrong Content: {wrong_content_score:.2f}, Participation: {participation_score:.2f}, Latency: {latency_score:.2f}, Score: {score:.2f}")

    return score


def updateLatencyScore(learning_args: LearningArguments, behavior_observations: dict[int, dict[int, dict[int, dict[str, float]]]]) -> np.ndarray:
    scores = np.ones(learning_args.n, dtype=float)

    sorted_behavior_observations_keys = sorted(behavior_observations.keys())
    latest_epoch = sorted_behavior_observations_keys[-1]

    effective_epochs = sorted_behavior_observations_keys[-learning_args.window_size:]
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
                target_latency_scores_per_observer.append(latency_score)

            if len(target_latency_scores_per_observer) < 2 * learning_args.f + 1:
                scores[target] *= LAMBDA_IDLE
                continue

            trimmed_target_latency_scores_per_observer = sorted(target_latency_scores_per_observer)[learning_args.f:len(target_latency_scores_per_observer) - learning_args.f]
            median = float(np.median(trimmed_target_latency_scores_per_observer))
            scores[target] = LAMBDA_DECAY * scores[target] + median

    max_score = scores.max()
    if max_score > 0:
        scores = scores / max_score

    print("[LatencyScore] Final normalized latency scores per process:")
    for i, s in enumerate(scores):
        print(f"  node-{i}: {s:.4f}")

    return scores


def updateReputation(learning_args: LearningArguments, behavior_observations: dict[int, dict[int, dict[int, dict[str, float]]]]) -> (np.ndarray, np.ndarray):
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
                    print(f"[INFO] Epoch {epoch}, target {target}: No usable evidence for reputation update; drift mean toward 0.5 and widen uncertainty.")

                # TODO: Fix the alpha/beta decay in case of processes where no update can be made.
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


def computeLatencyScore2(candidates: list[Committee], updated_latency_scores_per_process: np.ndarray, n: int) -> np.ndarray:
    log_neg_latency_scores = -np.log(updated_latency_scores_per_process)
    scores_per_candidate = []
    for candidate in candidates:
        score = 0.0
        for i in range(n):
            is_process_in_s_send_opt = (candidate.S_SEND_OPT >> (63 - i)) & np.uint64(1)
            is_process_in_s_echo_opt = (candidate.S_ECHO_OPT >> (63 - i)) & np.uint64(1)
            is_process_in_s_q_echo_opt = (candidate.S_Q_ECHO_OPT >> (63 - i)) & np.uint64(1)
            
            if is_process_in_s_send_opt == 1:
                score += log_neg_latency_scores[i]
            if is_process_in_s_echo_opt == 1:
                score += log_neg_latency_scores[i]
            if is_process_in_s_q_echo_opt == 1:
                score += log_neg_latency_scores[i]

        scores_per_candidate.append(score)

    return np.array(scores_per_candidate)


def computePriorCost(candidates: list[Committee], log_neg_reputation: np.ndarray, n: int) -> list[float]:
    scores_per_candidate = []
    for candidate in candidates:
        score = 0.0
        for i in range(n):
            is_process_in_s_send_opt = (candidate.S_SEND_OPT >> (63 - i)) & np.uint64(1)
            is_process_in_s_echo_opt = (candidate.S_ECHO_OPT >> (63 - i)) & np.uint64(1)
            is_process_in_s_q_echo_opt = (candidate.S_Q_ECHO_OPT >> (63 - i)) & np.uint64(1)
            
            if is_process_in_s_send_opt == 1:
                score += log_neg_reputation[i]
            if is_process_in_s_echo_opt == 1:
                score += log_neg_reputation[i]
            if is_process_in_s_q_echo_opt == 1:
                score += log_neg_reputation[i]

        scores_per_candidate.append(score)

    return np.array(scores_per_candidate)


def predictLatencyGivenCommittee(candidates: list[Committee], performance_model: xgb.XGBRegressor, n: int):
    rows = []
    for candidate in candidates:
        final_mask = candidate.S_SEND_OPT | candidate.S_ECHO_OPT | candidate.S_Q_ECHO_OPT
        bits = []
        for i in range(n):
            bits.append((final_mask >> np.uint64(63 - i)) & np.uint64(1))
        rows.append(bits)

    X = np.array(rows, dtype=np.float64)
    return performance_model.predict(X)


def getNextCommittees(alpha: np.ndarray, beta: np.ndarray, performance_model_per_process: dict[int, xgb.XGBRegressor] | None, learning_args: LearningArguments, current_epoch: int, updated_latency_scores_per_process: np.ndarray) -> dict[int, Committee]:
    committees_per_process = {}
    s_send_opt_size = int(np.ceil((learning_args.n + learning_args.f + 1) / 2))
    s_echo_opt_size = learning_args.f + 1
    s_q_echo_opt_size = 2 * learning_args.f + 1
    reputation = alpha / (alpha + beta)

    is_bootstrap = current_epoch < BOOTSTRAPPING_THRESHOLD
    if is_bootstrap:
        for process in range(learning_args.n):
            rng = make_custom_rng(process, current_epoch, learning_args.seed)
            counts = load_committee_counts(learning_args.learning_dir, process, learning_args.n)
            
            s_send_opt, s_send_rec = committeeGenerator(1.0 / (counts["s_send_opt"] + 1.0), rng, learning_args, s_send_opt_size)
            s_echo_opt, s_echo_rec = committeeGenerator(1.0 / (counts["s_echo_opt"] + 1.0), rng, learning_args, s_echo_opt_size)
            s_q_echo_opt, s_q_echo_rec = committeeGenerator(1.0 / (counts["s_q_echo_opt"] + 1.0), rng, learning_args, s_q_echo_opt_size)
            committee = Committee(s_send_opt, s_send_rec, s_echo_opt, s_echo_rec, s_q_echo_opt, s_q_echo_rec)
            
            update_committee_counts(counts, committee, learning_args.n)
            save_committee_counts(learning_args.learning_dir, process, learning_args.n, counts)
            
            committees_per_process[process] = committee  

        return committees_per_process

    for process in range(learning_args.n):
        rng = make_custom_rng(process, current_epoch, learning_args.seed)

        counts = load_committee_counts(learning_args.learning_dir, process, learning_args.n)
        total_appearances = sum(counts[role] for role in ("s_send_opt", "s_echo_opt", "s_q_echo_opt"))
        fairness_weight = 1.0 / (total_appearances + 1.0)
        fairness_weight = fairness_weight / fairness_weight.max()

        candidates = []
        for _ in range(NUM_CANDIDATES):
            theta_hat = rng.beta(alpha, beta)
            combined_weights = theta_hat * updated_latency_scores_per_process * fairness_weight
            s_send_opt, s_send_rec = committeeGenerator(combined_weights, rng, learning_args, s_send_opt_size)
            s_echo_opt, s_echo_rec = committeeGenerator(combined_weights, rng, learning_args, s_echo_opt_size)
            s_q_echo_opt, s_q_echo_rec = committeeGenerator(combined_weights, rng, learning_args, s_q_echo_opt_size)
            candidates.append(Committee(s_send_opt, s_send_rec, s_echo_opt, s_echo_rec, s_q_echo_opt, s_q_echo_rec))

        log_neg_reputation = -np.log(reputation)
        prior_cost = computePriorCost(candidates, log_neg_reputation, learning_args.n)
        latency_score = computeLatencyScore2(candidates, updated_latency_scores_per_process, learning_args.n)

        log_pred = None
        if performance_model_per_process is not None and performance_model_per_process.get(process):
            log_pred = predictLatencyGivenCommittee(candidates, performance_model_per_process[process], learning_args.n)

        t = max(1, current_epoch - BOOTSTRAPPING_THRESHOLD + 1)
        if learning_args.drift_detection and learning_args.drift_state is not None:
            last_drift = learning_args.drift_state.last_drift_epoch_per_process.get(process, -1)
            if last_drift >= 0:
                t = max(1, current_epoch - last_drift + 1)

        # beta_t = max(BETA_PRIOR_0 / t, 0.6)
        beta_t = 0.5
        acq = beta_t * prior_cost + (1 - beta_t) * latency_score

        top_k = max(1, int(round(len(acq) * TOP_CANDIDATE_FRACTION)))
        top_k_indices = np.argpartition(acq, top_k - 1)[:top_k]
        acq_top = acq[top_k_indices]

        T = max(np.std(acq), TOP_CANDIDATE_TEMP_FLOOR)

        logits = -(acq_top - acq_top.min()) / T
        w = np.exp(logits - logits.max())
        w /= w.sum()
        chosen = rng.choice(top_k_indices, p=w)

        committees_per_process[process] = candidates[chosen]

        update_committee_counts(counts, candidates[chosen], learning_args.n)
        save_committee_counts(learning_args.learning_dir, process, learning_args.n, counts)

        if learning_args.drift_detection and learning_args.learning_dir:
            predicted_ms = float(np.exp(log_pred[chosen]) - 1)
            upsert_predicted_latency_ms(learning_args.learning_dir, process, current_epoch + 1, predicted_ms)

    return committees_per_process


def printCommittees(committees: dict[int, Committee], n: int):
    for i in range(n):
        print(f"[{i}] Suggested committee: {committees[i]}")


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--learning_dir", required=True, help="directory with latency_*.csv and config_*.csv")
    parser.add_argument("--window_size", type=int, default=10)
    parser.add_argument("--n", type=int, default=5)
    parser.add_argument("--f", type=int, default=1)
    parser.add_argument("--seed", type=int, default=42, help="seed for the numpy RNG")
    parser.add_argument("--drift_detection", type=_parse_bool, default=False)
    parser.add_argument("--first_epoch", action="store_true", help="generate epoch-0 committees without any observation data")
    args = parser.parse_args(argv)

    assert args.n >= 3 * args.f + 1, "N needs to be at least 3f+1. Failing."

    learning_args = setup(args)

    if args.first_epoch:
        uniform = np.ones(args.n, dtype=float)
        next_committees_per_process = getNextCommittees(uniform, uniform, None, learning_args, 0, uniform)
        printCommittees(next_committees_per_process, learning_args.n)
        return 0

    current_epoch, behavior_observations, performance_observations = getObservations(learning_args)

    updated_alpha, updated_beta = updateReputation(learning_args, behavior_observations)

    updated_performance_model_per_process = None
    # updated_performance_model_per_process = updatePerformanceModel(learning_args, performance_observations)

    updated_latency_scores_per_process = updateLatencyScore(learning_args, behavior_observations)

    next_committees_per_process = getNextCommittees(updated_alpha, updated_beta, updated_performance_model_per_process, learning_args, current_epoch, updated_latency_scores_per_process)

    printCommittees(next_committees_per_process, learning_args.n)

    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))