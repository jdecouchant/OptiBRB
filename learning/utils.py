import argparse
import csv
import hashlib
import math
import os
import sys

import numpy as np
import xgboost as xgb

from learning.constants import *
from collections import defaultdict
from learning.entity import Committee, LearningArguments, PerformanceObservation, DriftState
from dataclasses import fields


def _bits_to_uint64(s: str) -> np.uint64:
    """Parse a 64-char binary digit string into np.uint64.

    np.uint64(x) raises OverflowError for x >= 2^63 on some numpy builds
    because it calls PyLong_AsLong (signed) internally.  Going via frombuffer
    reinterprets the raw bytes and avoids that path.
    """
    x = int(s, 2)
    return np.frombuffer(x.to_bytes(8, byteorder='little'), dtype=np.uint64)[0]


def _parse_bool(value: str) -> bool:
    if isinstance(value, bool):
        return value
    normalized = value.strip().lower()
    if normalized in {"1", "true", "yes", "on", "t", "y"}:
        return True
    if normalized in {"0", "false", "no", "off", "f", "n"}:
        return False
    raise argparse.ArgumentTypeError(f"invalid boolean: {value!r}")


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


def _latency_log_path(learning_dir: str, process: int) -> str:
    return os.path.join(learning_dir, f"committee_latency_log_{process}.csv")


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


def upsert_predicted_latency_ms(learning_dir: str, process: int, epoch: int, predicted_ms: float) -> None:
    path = _latency_log_path(learning_dir, process)
    rows = _read_latency_log(path)
    rows.setdefault(epoch, {"predicted_ms": None, "actual_ms": None})
    rows[epoch]["predicted_ms"] = float(predicted_ms)
    _write_latency_log(path, rows)


def upsert_actual_latency_ms(learning_dir: str, process: int, epoch: int, actual_ms: float) -> None:
    path = _latency_log_path(learning_dir, process)
    rows = _read_latency_log(path)
    rows.setdefault(epoch, {"predicted_ms": None, "actual_ms": None})
    rows[epoch]["actual_ms"] = float(actual_ms)
    _write_latency_log(path, rows)


def record_actual_latencies(learning_dir: str, performance_observations: dict, n: int) -> None:
    """Persist the median latency observed by each process per epoch to the per-process latency log."""
    for epoch, obs_per_process in performance_observations.items():
        for process in range(n):
            obs_list = obs_per_process.get(process, [])
            if not obs_list:
                continue
            actual = float(np.median([o.latency_ms for o in obs_list]))
            upsert_actual_latency_ms(learning_dir, process, epoch, actual)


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
    values = {}
    with open(config_csv, newline="") as f:
        reader = csv.reader(f)
        for row in reader:
            if not row:
                continue
            name, bits = row[0].strip(), row[1].strip()
            values[name] = _bits_to_uint64(bits)
 
    valid_names = {f.name for f in fields(Committee)}
    missing = valid_names - values.keys()
    extra = values.keys() - valid_names
    if missing:
        raise ValueError(f"CSV is missing fields: {missing}")
    if extra:
        raise ValueError(f"CSV has unexpected fields: {extra}")
 
    return Committee(**values)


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


def parse_performance_observations(observations: list[tuple[int, str, str, str]]) -> dict[int, dict[int, list[PerformanceObservation]]]:
    '''
    Output: epoch -> observer -> list of PerformanceObservations
    '''
    performance_observations = defaultdict(lambda: defaultdict(list[PerformanceObservation]))
    for epoch, latency_csv, _, _ in observations:
        with open(latency_csv) as lc:
            reader = csv.DictReader(lc)
            for row in reader:
                proc_idx = int(row["process"].split("-")[1])
                latency = float(row["latency_ms"])
                s_send_opt = _bits_to_uint64(row['s_send_opt'])
                s_send_rec = _bits_to_uint64(row['s_send_rec'])
                s_echo_opt = _bits_to_uint64(row['s_echo_opt'])
                s_echo_rec = _bits_to_uint64(row['s_echo_rec'])
                s_q_echo_opt = _bits_to_uint64(row['s_q_echo_opt'])
                s_q_echo_rec = _bits_to_uint64(row['s_q_echo_rec'])

                perf_obs = PerformanceObservation(proc_idx, latency, s_send_opt, s_send_rec, s_echo_opt, s_echo_rec, s_q_echo_opt, s_q_echo_rec)
                performance_observations[epoch][proc_idx].append(perf_obs)

    return performance_observations


def parse_behavior_observations(observations: list[tuple[int, str, str, str]], selected_map: dict[int, dict[int, list[int]]], learning_args: LearningArguments) -> dict[int, dict[int, dict[int, dict[str, float]]]]:
    """
    Output: epoch -> observer -> target -> metric -> value

    selected_map is epoch -> target -> observer indices; a row is kept only if
    its observer was selected for its target (rows for targets absent from the
    map are kept unfiltered). The filter is per-row rather than per-file
    because each target now has its own observer set.
    """
    raw = defaultdict(lambda: defaultdict(lambda: defaultdict(lambda: defaultdict(float))))
    for epoch, _, _, obs_dir in observations:
        selected_for_epoch = {t: set(obs) for t, obs in selected_map.get(epoch, {}).items()}
        for fname in sorted(os.listdir(obs_dir)):
            if not fname.endswith(".csv"):
                continue
            file_node = parse_node_idx(fname[:-len(".csv")])
            if file_node is None:
                continue
            path = os.path.join(obs_dir, fname)
            try:
                with open(path, newline="") as fh:
                    reader = csv.DictReader(fh)
                    for row in reader:
                        observer = parse_node_idx(row.get("id", ""))
                        target = parse_node_idx(row.get("target", ""))
                        if observer is None or target is None or observer == target:
                            continue
                        allowed = selected_for_epoch.get(target)
                        if allowed is not None and observer not in allowed:
                            continue
                        for col in ALL_METRICS:
                            # TODO: Think how to handle these None.
                            v = parse_float_or_none(row.get(col, ""))
                            if v is None:
                                continue
                            raw[epoch][observer][target][col] = v
            except (OSError, csv.Error) as e:
                print(f"[final] warning: failed to parse {path}: {e}", file=sys.stderr)
                continue
    return raw


def shape_neg(x, x0, tau, missing_score=0.05, one_sided=False):
    if x is None or math.isnan(x):
        return None
    if x >= 9999999:
        return missing_score
    if one_sided and x <= x0:
        return 1.0
    return math.exp(-np.abs((x - x0) / tau))


def hash_seed(*parts) -> int:
    h = hashlib.sha256("|".join(str(p) for p in parts).encode()).digest()[:4]
    return int.from_bytes(h, "big")


def _selected_processes_path(learning_dir: str, process_id: int) -> str:
    return os.path.join(learning_dir, SELECTED_PROCESSES_FILE.format(process_id=process_id))


def _read_selected_processes(learning_dir: str, process_id: int) -> dict[int, dict[int, list[int]]]:
    path = _selected_processes_path(learning_dir, process_id)
    out: dict[int, dict[int, list[int]]] = {}
    if not os.path.exists(path):
        return out
    with open(path, newline="") as fh:
        reader = csv.DictReader(fh)
        for row in reader:
            try:
                epoch = int(row["epoch"])
                target = int(row["target"])
            except (KeyError, TypeError, ValueError):
                # Old-format rows (epoch,selected — no target column) are
                # skipped; the whole file is deterministically regenerated
                # in the new format by selectProcesses.
                continue
            sel = [int(x) for x in str(row.get("selected", "")).split(";") if x.strip() != ""]
            out.setdefault(epoch, {})[target] = sorted(sel)
    return out


def _write_selected_processes(learning_dir: str, process_id: int, mapping: dict[int, dict[int, list[int]]]) -> None:
    path = _selected_processes_path(learning_dir, process_id)
    tmp = path + ".tmp"
    with open(tmp, "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["epoch", "target", "selected"])
        for epoch in sorted(mapping):
            for target in sorted(mapping[epoch]):
                w.writerow([epoch, target, ";".join(str(p) for p in sorted(mapping[epoch][target]))])
    os.replace(tmp, path)  # atomic on POSIX


def _select_processes_for_epoch(epoch: int, process_id: int, target: int, learning_args: LearningArguments) -> list[int]:
    """Deterministically pick N-F observer indices for this (epoch, target), seeded by process_id.

    The target is excluded from the candidate pool: a target never scores
    itself (observer == target rows are discarded downstream), so drawing the
    N-F observers from the other N-1 processes guarantees N-F usable scores
    per target even in the tight n == 3f+1 configuration, where a target
    inside its own observer set would otherwise be left with only 2f scores —
    below the 2f+1 aggregation quorum.
    """
    rng = np.random.default_rng(hash_seed(learning_args.seed, process_id, epoch, target, "selected_processes"))
    candidates = np.array([p for p in range(learning_args.n) if p != target])
    size = min(learning_args.n - learning_args.f, len(candidates))
    chosen = rng.choice(candidates, size=size, replace=False)
    return sorted(int(x) for x in chosen)


def get_epoch_files(learning_dir: str, min_epoch: int = 0) -> list[tuple[int, str, str, str]]:
    """Return sorted (epoch_num, latency_csv, config_csv, observation path) triples."""
    out: list[tuple[int, str, str, str]] = []
    for name in os.listdir(learning_dir):
        if not name.startswith("latency_") or not name.endswith(".csv"):
            continue
        try:
            n = int(name[len("latency_"):-len(".csv")])
        except ValueError:
            continue
        if n < min_epoch:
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


def selectProcesses(learning_args: LearningArguments, latest_epoch: int, process_id: int) -> dict[int, dict[int, list[int]]]:
    """Return epoch -> target -> selected observer indices for the given process_id.

    Each process deterministically picks, per target, N-F observers from the
    other N-1 processes, seeded by its own ID so different processes observe
    different subsets.
    """
    previously_selected_processes_per_epoch = _read_selected_processes(learning_args.learning_dir, process_id)
    last_known = max(previously_selected_processes_per_epoch.keys(), default=-1)
    changed = False
    for epoch in range(last_known + 1, latest_epoch + 1):
        previously_selected_processes_per_epoch[epoch] = {
            target: _select_processes_for_epoch(epoch, process_id, target, learning_args)
            for target in range(learning_args.n)
        }
        changed = True

    if changed:
        _write_selected_processes(learning_args.learning_dir, process_id, previously_selected_processes_per_epoch)

    return previously_selected_processes_per_epoch


def getEpochFiles(learning_args: LearningArguments, min_epoch: int = 0) -> tuple[int, list[tuple[int, str, str, str]], dict[int, dict[int, list[PerformanceObservation]]]]:
    """Load epoch files and performance observations (shared across all processes).

    Returns (current_epoch, observations_list, performance_observations).
    Callers then drive the per-process behavior-observation parsing themselves.
    """
    observations = get_epoch_files(learning_args.learning_dir, min_epoch=min_epoch)
    if not observations:
        raise ValueError(f"no observations found in {learning_args.learning_dir} (min_epoch={min_epoch})")

    current_epoch = observations[-1][0]
    performance_observations = parse_performance_observations(observations)
    return current_epoch, observations, performance_observations


def getBehaviorObservationsForProcess(
    observations: list[tuple[int, str, str, str]],
    learning_args: LearningArguments,
    process_id: int,
    current_epoch: int,
) -> tuple[dict[int, dict[int, dict[int, dict[str, float]]]], dict[int, dict[int, list[int]]]]:
    """Parse behavior observations using process_id's own per-target observer sets.

    Returns (behavior_observations, selected_map) so callers can log the
    selection without triggering a second call to selectProcesses;
    selected_map is epoch -> target -> observer indices.
    """
    selected_map = selectProcesses(learning_args, current_epoch, process_id)
    return parse_behavior_observations(observations, selected_map, learning_args), selected_map


def getObservations(learning_args: LearningArguments, min_epoch: int = 0) -> (int, dict[int, dict[int, dict[int, dict[str, float]]]], dict[int, dict[int, list[PerformanceObservation]]]):
    """
    Output: epoch -> observer -> target -> metric -> value

    Pass min_epoch = last_processed_epoch + 1 when incremental state is
    available so only new epoch files are read from disk.

    Deprecated: use getEpochFiles + getBehaviorObservationsForProcess for
    per-process observation selection.
    """
    current_epoch, observations, performance_observations = getEpochFiles(learning_args, min_epoch=min_epoch)
    selected_processes_per_epoch = selectProcesses(learning_args, current_epoch, process_id=0)
    behavior_observations = parse_behavior_observations(observations, selected_processes_per_epoch, learning_args)
    return current_epoch, behavior_observations, performance_observations


def aggregateScoresForTarget(target_scores_per_observer: list, previous_reputation, learning_args: LearningArguments) -> float | None:
    if not target_scores_per_observer:
        return None
    
    n = len(target_scores_per_observer)
    if n >= 2 * learning_args.f + 1:
        sorted_obs = sorted(target_scores_per_observer, key=lambda t: t[1])
        kept = sorted_obs[learning_args.f:n - learning_args.f]
        wnum = sum(max(EPSILON_FLOOR, previous_reputation[o]) * s
                   for o, s in kept)
        wden = sum(max(EPSILON_FLOOR, previous_reputation[o])
                   for o, _ in kept)
        if wden == 0:
            return None
        return wnum / wden
    return None


def detectLatencyDriftForEpoch(state: DriftState, process: int, epoch_num: int, learning_args: LearningArguments) -> None:
    if epoch_num < learning_args.bootstrapping_threshold:
        return

    last_drift_ep = state.last_drift_epoch_per_process.get(process, -1)
    if last_drift_ep >= 0:
        elapsed = epoch_num - last_drift_ep + 1
        effective_window = min(elapsed, learning_args.window_size)
    else:
        effective_window = learning_args.window_size

    path = _latency_log_path(learning_args.learning_dir, process)
    rows = _read_latency_log(path)

    min_pred_epoch = learning_args.bootstrapping_threshold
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

    intended_window = epoch_num - start_epoch + 1
    if intended_window <= 0 or len(rel_errors) < intended_window:
        return

    avg_rel_err = float(np.mean(rel_errors))

    print(
        f"[drift-log] process={process} epochs={used_epochs} avg_rel_error={avg_rel_err:.2%} (window={effective_window})"
    )

    if avg_rel_err > DRIFT_REL_ERROR_THRESHOLD:
        cooldown_ok = (
            last_drift_ep < 0
            or epoch_num - last_drift_ep >= DRIFT_COOLDOWN_EPOCHS
        )
        if cooldown_ok:
            state.last_drift_epoch_per_process[process] = epoch_num
            state.last_drift_signal = "latency"
            print(
                f"\n[drift] XGB latency drift for process {process} @ epoch {epoch_num} "
                f"(avg_rel_err={avg_rel_err:.1%}, window={effective_window})\n"
            )


def updateDriftDetector(state: DriftState, unprocessed_epochs: list[int], learning_args: LearningArguments) -> None:
    for epoch in unprocessed_epochs:
        if epoch in state.processed_epochs:
            continue
        for process in range(learning_args.n):
            detectLatencyDriftForEpoch(state, process, epoch, learning_args)
        state.processed_epochs.add(epoch)


def buildTrainingData(performance_observations: list[PerformanceObservation], learning_args: LearningArguments) -> (np.ndarray, np.ndarray):
    rows = []
    latencies = []
    for obs in performance_observations:
        final_mask = obs.s_send_opt | obs.s_echo_opt | obs.s_q_echo_opt
        bits = []
        for i in range(learning_args.n):
            bits.append((final_mask >> np.uint64(63 - i)) & np.uint64(1))
        rows.append(bits)
        latencies.append(obs.latency_ms)

    X = np.array(rows, dtype=np.float64)
    y = np.array(latencies, dtype=np.float64)
    return X, y


def setup(args) -> LearningArguments:
    rng = np.random.default_rng(seed=args.seed)

    drift_state_path = None
    drift_state = None
    if args.drift_detection:
        drift_state_path = os.path.join(args.learning_dir, DRIFT_STATE_FILE)
        drift_state = DriftState.load(args.learning_dir)

    return LearningArguments(args.n, args.f, args.learning_dir, args.window_size, args.seed, args.drift_detection, rng, drift_state, drift_state_path, bootstrapping_threshold=args.bootstrapping_threshold, exploration_prob=getattr(args, "exploration_prob", 0.03))


def processSamplingForCommittee(weights: np.ndarray, rng: np.random.Generator, learning_args: LearningArguments) -> np.ndarray:
    '''
    Efaimidis-Spirakis Random Weighted sampling
    '''
    u = rng.random(learning_args.n)
    # weights can be exactly 0 for excluded/quota-filled processes; log(u)/0 -> -inf,
    # which is the intended key (sorts them out of the top-k selection below).
    with np.errstate(divide="ignore"):
        keys = np.log(u) / weights
    return np.argsort(keys)


def load_committee_counts(learning_dir: str, process: int, n: int) -> dict:
    path = os.path.join(learning_dir, f"process_{process}_committee_counts.csv")
    counts = {role: np.zeros(n, dtype=float) for role in COMMITTEE_ROLES}
    if not os.path.exists(path):
        return counts
    with open(path, newline="") as f:
        for row in csv.DictReader(f):
            role = row["role"]
            if role in counts:
                for i in range(n):
                    counts[role][i] = float(row[f"node_{i}"])
    return counts


def save_committee_counts(learning_dir: str, process: int, n: int, counts: dict):
    path = os.path.join(learning_dir, f"process_{process}_committee_counts.csv")
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["role"] + [f"node_{i}" for i in range(n)])
        for role in COMMITTEE_ROLES:
            w.writerow([role] + [int(counts[role][i]) for i in range(n)])


def update_committee_counts(counts: dict, committee: Committee, n: int):
    role_masks = [
        ("s_send_opt",   committee.S_SEND_OPT),
        ("s_send_rec",   committee.S_SEND_REC),
        ("s_echo_opt",   committee.S_ECHO_OPT),
        ("s_echo_rec",   committee.S_ECHO_REC),
        ("s_q_echo_opt", committee.S_Q_ECHO_OPT),
        ("s_q_echo_rec", committee.S_Q_ECHO_REC),
    ]
    for role, mask in role_masks:
        for i in range(n):
            if (mask >> np.uint64(63 - i)) & np.uint64(1):
                counts[role][i] += 1


def committeeGenerator(weights: np.ndarray, rng: np.random.Generator, learning_args: LearningArguments, optimistic_committee_size: int) -> (np.uint64, np.uint64):
    keys = processSamplingForCommittee(weights, rng, learning_args)
    optimistic_committee_selected = keys[-optimistic_committee_size:]
    recovery_committee_selected = keys[-(optimistic_committee_size + learning_args.f):]

    optimistic_committee = np.uint64(0)
    recovery_committee = np.uint64(0)
    for i in optimistic_committee_selected:
        optimistic_committee |= (np.uint64(1) << np.uint64(63 - int(i)))

    for i in recovery_committee_selected:
        recovery_committee |= (np.uint64(1) << np.uint64(63 - int(i)))

    return optimistic_committee, recovery_committee


