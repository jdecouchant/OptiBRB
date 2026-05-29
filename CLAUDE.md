# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

A research codebase comparing Byzantine Reliable Broadcast (BRB) protocols under Byzantine faults, plus an adaptive committee-selection learning loop for the optimistic protocol (OptiBRB). Three layers cooperate:

1. **C++ protocol layer** (`src/`) — the BRB processes, compiled and run inside Docker.
2. **Go test harness** (`test/`) — orchestrates Docker containers, applies network emulation, verifies correctness, collects per-process logs/CSVs.
3. **Learning loop** (`test/learn/` + `learning/`) — a Go driver that runs OptiBRB over many epochs, after each epoch feeding the collected observations to a Python learner that returns the next committee.

The C++ code is **never built locally** — it is compiled inside `docker/Dockerfile`. There is no local C++ toolchain step.

## Scope note (per project owner)

When working in `learning/`, only `final_learning.py` and the `plot_*.py` scripts are relevant. The `OBSOLETE_*.py` files (and their `learners` map entries `boosted`/`ts`/`ridgerl`/`mahalanobis`) are dead and should be ignored. In `src/protocols/`, only `OptiBRB.*` and `BrachaHandler.*` matter; `StreamlinedBracha*`, `OptimisticBRB*`, and `OptimisticBRBNaive*` are not maintained.

## Commands

Submodules (`salticidae`, `libhotstuff`, `quill`) must be present — they are pinned forks:
```bash
git submodule update --init --recursive
```

**Run integration tests** (from `test/`). The harness builds the Docker image, spins up N containers, runs the protocol, then verifies:
```bash
cd test && go run . -config=<path-to-config.json> -runs=1
```
`-runs=N` runs N independent test instances in parallel (default 3); each gets its own Docker subnet `172.{20+testID}.0.0/16`. Logs land in `test/runs/<timestamp>/`.

**Run a single learning experiment** (from `test/learn/`). This is the primary entry point — it generates `test/configs/config_learning.json` each epoch, invokes the harness above with `-runs=1`, collects CSVs, and calls the Python learner:
```bash
cd test/learn && go run . -config=experiments/f_1_static_silent_seed_0/config.json
```
The same driver runs a **throughput sweep** instead of a learning loop when the config has a `throughput_sweep` array.

**Batch experiment runners** (from `test/learn/`):
```bash
./run_trust_experiments.sh     # all experiments/trust/*, archives + replots
./run_throughput.sh            # all experiments/throughput_*/
```

**Python environment**: the Go driver invokes `learning/.env/bin/python3` directly (a venv at `learning/.env`). Install deps with `pip install -r learning/requirements.txt` into that venv.

## Architecture

### C++ protocol layer (`src/`)

`main.cpp` parses positional CLI args (see `constants::USAGE_STRING`) and instantiates one handler based on `<mode>`: `1=BrachaHandler`, `2=StreamlinedBracha`, `3=OptiBRB`. Each process is one container; `node-0` is always the designated broadcaster (`constants::BROADCASTER_NODE_ID`).

`Handler` (`handler.h`/`handler.cpp`) is the shared base: owns the salticidae `PeerNetwork`, peer tables, the broadcast counter, logging helpers, and — critically — `SendMessage`, which is where **Byzantine behavior is injected**. The `ByzantineType` (NONE / SILENT / SLOW / EQUIVOCATE) is checked on every send; EQUIVOCATE flips a 50% coin to swap the payload for `MALICIOUS_MESSAGE`. The `broadcast_to(peers, self_in_set, msg, on_self)` template fans a message out to a peer set and optionally delivers to self.

**OptiBRB** (`OptiBRB.h`/`OptiBRB.cpp`) is the protocol of interest. Key ideas:
- A **committee** (binary membership vector of length `n`, `|committee| == Q` where `Q = ceil((n+f+1)/2)`) drives a fast optimistic path. `build_committees` precomputes the per-phase peer sets (SEND/ECHO/Q-ECHO) for both the *optimistic* path and the larger *recovery* path, plus their set-differences and self-membership flags — everything is precomputed once because it is on the hot path.
- **Fast path**: SEND → (ECHO) → Q-ECHO among the committee. **Recovery path**: triggered per broadcast-id on timeout (`RECOVERY_TIMEOUT_S`), it falls back to a fuller quorum and READY amplification (`try_amplify_ready`). `recovery_enabled` is the per-bid switch; a `timeout_sweeper` timer drives expiries.
- **Observations** are the learning signal. As the protocol runs, each process records, per broadcast-id and per observed target, a `PhaseObs` (was the phase expected/received, latency since SEND, message count, equivocation, wrong-content). These are flushed per epoch to `<id>_obs.csv` via a quill `CsvWriter` with the schema in `ObservationCsvSchema`. This is how a process forms an opinion of every other process.
- Optional **consensus** (`run_consensus`): when enabled OptiBRB embeds a libhotstuff `HotStuffApp` (on `port+10000`) to agree on per-epoch ordering of observations; the harness then checks all honest nodes agree.

**BrachaHandler** is the classic 3-phase baseline (SEND → ECHO → READY, deliver after `2f+1` READYs) used for latency/throughput comparison. It also emits per-bid latency CSVs but no observation CSVs.

### Go test harness (`test/`)

`start.go` is the orchestrator: phase 1 `docker-compose up` all instances in parallel, phase 2 wait (`messageWaitTimeout`), phase 3 verify + `saveLogs` + teardown. `docker.go` generates the compose file; `nodes.go` assigns container names/IPs/ports; `network.go` applies `tc`-based delay/jitter emulation (and `slow:NNN` Byzantine delays); `verify.go` enforces the safety properties (all honest nodes deliver the same message once or none deliver; Byzantine broadcaster ⇒ no-delivery is acceptable; consensus agreement when enabled); `logs.go` parses container logs and `docker cp`s the `*_obs.csv` / latency / participation CSVs out.

### Learning loop (`test/learn/main.go` + `learning/final_learning.py`)

Per epoch, `main.go`:
1. writes `config_learning.json` (merging `slow:NNN` faults into the network config, applying `switched_byzantine_nodes` at `switch_epoch` for adaptive-fault experiments),
2. runs the harness (`-runs=1`),
3. copies that run's artifacts into the experiment's `data/` dir as `epoch_N.csv`, `latency_N.csv`, `config_N.csv`, `observations_N/`, and appends consolidated `summary.csv` / `netstats.csv`,
4. invokes `final_learning.py`, then parses its stdout for the line `Suggested committee: [node-i, ...]` to get the next committee.

`final_learning.py` (`run_pipeline`):
- **Reputation** (`compute_reputation`): a discounted Beta(α,β) trust system. For each epoch and target it aggregates every *other* process's observations into a single trust-weighted score, with f-trimming when ≥2f+1 observers exist and a trust-weighted median when only ≥f+1 do — so a Byzantine minority can neither frame an honest node (equivocation needs a trust-weighted majority of accusers) nor be hidden. Latency metrics are scored *relative* to the epoch's population baseline (`compute_per_target_relative_scores`). Outputs `trust_scores.csv` and `reputation_state.csv`.
- **Surrogate**: an XGBoost regressor (`prepare_data_and_train_xgboost`) maps a committee vector → log(latency+1), trained on the recent window of `(committee, aggregate_latency)` pairs.
- **Selection** (`get_best_committee`): samples candidate committees weighted by trust (Efraimidis–Spirakis) plus near-greedy top-Q candidates, scores each by a πBO-style tempered blend of the XGBoost prediction and a `-log(trust)` prior cost (prior dominates early / after drift, surrogate dominates later), then stochastically picks among the top-K via softmax.
- **Bootstrap**: before `BOOTSTRAPPING_THRESHOLD` epochs, committees are generated randomly with anti-repeat weighting (`generate_bootstrap_committee`).
- **Drift detection** (optional, `--drift_detection`): compares persisted predicted vs. actual committee latency over the window; on `>DRIFT_REL_ERROR_THRESHOLD` it records a drift epoch (state in `drift_state.pkl`) which resets the πBO schedule so the trust prior re-dominates.

Plotting scripts (`learning/plot_summary.py`, `plot_latency_throughput.py`, `plot_trust_scores.py`) are invoked by the Go driver at the end of a run and render from the consolidated CSVs.

## Conventions and gotchas

- **Epochs are message-bound**: one epoch ends after a fixed number of messages are BRB-delivered (`num_messages`), not after a wall-clock duration. The number of per-target observations therefore scales with `num_messages`.
- **Broadcast IDs** are `nodeName:counter`; the harness parses them to attribute deliveries. Container names are prefixed per test instance (e.g. `t0-node-3`), so node-index parsing must `rsplit("-", 1)`.
- A **5-second startup delay** (`STARTUP_DELAY_US`) is mandatory before broadcasting — salticidae peer connections need time to establish; broadcasting earlier silently drops messages.
- Committee membership must satisfy `|committee| == Q = ceil((n+f+1)/2)`; OptiBRB aborts on mismatch. The learning loop and `n >= 3f+1` are validated up front.
- The Go↔Python contract is **stdout text**: the driver greps `Suggested committee: [...]`. Changing that print format breaks the loop silently (it keeps the previous committee on parse failure).
- Adaptive faults only support the *same* set of target nodes switching fault type (no mobile Byzantine faults); the driver fatals otherwise.
- C++ style: `.clang-format` sets `IndentWidth: 4`, no arg/param bin-packing.
