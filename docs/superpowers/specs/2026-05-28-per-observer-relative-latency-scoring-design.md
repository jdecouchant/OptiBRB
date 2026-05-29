# Per-Observer Relative Latency Scoring

**Date:** 2026-05-28
**Scope:** `learning/final_learning.py`

## Motivation

The reputation system in `compute_reputation` currently ignores latency and
jitter metrics. `METRIC_WEIGHTS` (`final_learning.py:578-584`) only scores
`echo_participation_rate`, `q_echo_participation_rate`,
`ready_participation_rate`, `recovery_rate`, and `wrong_content`.

This leaves the system blind to nodes that are honest-but-slow. In the
`static_adversary_honest_and_large_delays` experiment, nodes 1, 2, 3 are
honest but sit on a 300ms link (vs. 50ms for the rest). Their trust stays
at 0.995 — identical to the fast nodes — and the weighted committee
sampler can't prefer fast nodes over slow ones. Latency oscillates
between ~170ms and ~1200ms for the entire 30-epoch run.

An earlier commented-out version of `METRIC_WEIGHTS` (lines 565-577) did
include latency, but with hardcoded absolute baselines
(`BASELINE_ECHO_LAT = 50ms`, etc.). That approach fails the moment the
network's actual baseline differs from the constant: in the
large-delays experiment, a 50ms baseline would flag every node as
suspicious.

## Approach

Replace the absolute-baseline idea with **per-observer relative scoring**:
each observer compares each target's latency against the median of *its
own* measurements that epoch. A node consistently slower than its peers
scores badly regardless of the absolute network speed. The reputation
system becomes adaptive to network conditions without explicit baseline
tuning.

### Why per-observer (not population-wide)

Different observers see different absolute latencies because of their
network position. If observer A's measurements are uniformly 30ms higher
than observer B's, both should still rank the same target as the
outlier. A per-observer baseline normalizes this out before scoring.

A population-wide baseline (median-of-medians across targets) would
work too, but it mixes positional differences across observers into one
number. The per-observer scheme also fits the existing
`evidence_from_obs` shape, which already operates on one
(observer, target) pair at a time.

### Scope of metrics

Three metrics enter the scoring under this scheme:

- `avg_echo_latency`
- `avg_q_echo_latency`
- `avg_ready_latency`

Jitter metrics are deliberately excluded. Jitter is variance-of-latency;
a node with bad median latency usually has bad jitter too, so adding
jitter mostly double-counts. Keeping the metric set narrow also keeps
each weight high enough to actually move the aggregate score.

## Algorithm

For each epoch, for each observer, for each of the three latency metrics:

1. Collect the observer's values across all targets it observed this
   epoch for that metric.
2. If fewer than **2f+1** targets have a value for the metric, skip
   the metric for this observer this epoch. The check is per-metric:
   an observer may have enough samples for `avg_echo_latency` but not
   `avg_ready_latency`, in which case echo contributes and ready is
   skipped.
3. Otherwise compute `x0 = median(values)` and `tau = 0.5 * x0`.
4. Score each target's latency for that metric as
   `s = shape_neg(target_latency, x0, tau)
      = exp(-|target_latency - x0| / tau)`,
   with metric weight `w = 0.5`, and fold into the existing
   `evidence_from_obs` accumulator (`num += w * s; den += w`).

A target at the observer's median scores ~1.0. A target at 1.5× the
median scores `exp(-1) ≈ 0.37`. A target at 2× the median scores
`exp(-2) ≈ 0.14`. The factor of 0.5 in `tau` encodes the intuition
"twice as slow as your peers starts looking suspicious."

The 2f+1 minimum-sample threshold matches the trim threshold used
elsewhere in the file. With f=3 that's 7 targets; honest observers in
committees of size Q = ⌈(n+f+1)/2⌉ = 9 easily clear this. Observers
that received from fewer than 7 targets have weak data and correctly
contribute nothing to the latency dimension.

## Code Structure

All changes live in `learning/final_learning.py`. No other modules,
configs, or scripts change.

### 1. New `METRIC_WEIGHTS` entries

Three entries added with a new sentinel `kind`:

```python
METRIC_WEIGHTS = {
    "echo_participation_rate":   ("pos", 1.0, 0.33, 1.0),
    "q_echo_participation_rate": ("pos", 1.0, 0.33, 1.0),
    "ready_participation_rate":  ("pos", 1.0, 0.33, 1.0),
    "recovery_rate":             ("neg", 0.0, 0.33, 5.0),
    "wrong_content":             ("neg", 0.0, 1.0, 3.0),
    "avg_echo_latency":          ("neg_relative", None, None, 0.5),
    "avg_q_echo_latency":        ("neg_relative", None, None, 0.5),
    "avg_ready_latency":         ("neg_relative", None, None, 0.5),
}
```

The `x0` and `tau` columns are unused for `neg_relative` entries — the
baseline is computed dynamically per observer. They are kept as `None`
to preserve the tuple shape that the rest of the code unpacks.

### 2. New helper: `compute_observer_baselines`

```python
def compute_observer_baselines(
    observer_data: dict[int, dict[str, float]]
) -> dict[str, float | None]:
    """
    observer_data: {target: {metric: value}} for one observer in one epoch.
    Returns {metric: baseline} for each relative-scored metric, or None
    when fewer than 2f+1 targets have a value for that metric.
    """
```

Called once per observer per epoch. Iterates the three relative metrics,
collects values across the observer's targets, applies the 2f+1
threshold, and returns the per-metric median (or `None`).

### 3. `evidence_from_obs` signature change

New parameter `baselines: dict[str, float | None]`:

```python
def evidence_from_obs(
    obs: dict,
    baselines: dict[str, float | None],
) -> tuple[float | None, float, bool]:
```

Inside the metric loop, when `kind == "neg_relative"`:

- If `baselines.get(metric) is None`: `continue` (metric skipped this
  observer this epoch).
- Otherwise: `x0 = baselines[metric]`, `tau = 0.5 * x0`,
  `s = shape_neg(v, x0, tau)`, accumulated with weight `w` as today.

The existing `"pos"` and `"neg"` branches are unchanged.

### 4. Caller updates in `compute_reputation`

Around line 837, before the per-target loop, lift baseline computation
out to the observer level:

```python
observer_baselines = {
    observer: compute_observer_baselines(collapsed[observer])
    for observer in collapsed
}
for target in range(N):
    per_observer = []
    for observer in collapsed:
        if observer == target:
            continue
        obs = collapsed[observer].get(target)
        if not obs:
            continue
        s, w, eq = evidence_from_obs(obs, observer_baselines[observer])
        ...
```

Baselines are computed once per observer per epoch, then reused across
all targets that observer scored. No quadratic blow-up.

### 5. Unchanged

Drift detection, πBO scheduling, XGBoost training, committee sampling,
the Beta update with caps and floors, and `compute_reputation_v2`
(the shadow scorer) are all untouched. The change is confined to how
`evidence_from_obs` derives its score.

## Validation

The five existing experiments under
`test/learn/trust_results/` serve as the test bed. Each experiment
produces `trust_scores.csv`, `committee_latency_log.csv`, `summary.csv`,
and `summary.png`. We diff these between current `main` and the new
branch.

**Must-improve case:**

- `static_adversary_honest_and_large_delays`: nodes 1, 2, 3 must show
  trust below the fast nodes (today they all sit at 0.995). Target:
  byzantine trust 0.5-0.7 within 5-10 epochs of bootstrap completing;
  `committee_latency_log.csv` showing mostly fast committees
  (~170ms) by epoch ~15.

**Must-not-regress cases:**

- `static_adversary_silent_and_honest_reporting`: byzantine trust on
  nodes 1, 2, 3 still reaches ~0.05; honest collateral (node_12 at
  0.139 today) does not get worse.
- `static_adversary_equivocate_with_p_50`: byzantine trust on nodes
  1, 2, 3 does not get *higher* than the current 0.29-0.32 band.

**Could-improve (bonus) cases:**

- `adaptive_adversary_honest_to_silent` and
  `adaptive_adversary_honest_to_equivocate`: latency signal may
  trigger one or two epochs faster than participation_rate / equiv
  alone. Not a release criterion.

No new test code is written. `test/learn/run_trust_experiments.sh`
re-runs all five experiments end-to-end and emits the same artifacts;
comparison is by reading the resulting CSVs and plots.

## Out of Scope

- Changing `LAMBDA_DECAY`, `EPSILON_FLOOR`, `BETA_HARD_PENALTY`, or any
  other reputation hyperparameter.
- Coupling drift detection to a temporary `LAMBDA_DECAY` reduction.
- Softening the `BETA_HARD_PENALTY` majority gate.
- Reducing collateral damage on honest committee members.
- Adding jitter metrics.
- A population-wide baseline alternative.

Each of those is a defensible follow-up but evaluated separately so the
effect of relative latency scoring can be measured in isolation.
