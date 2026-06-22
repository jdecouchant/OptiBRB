# Byzantine Reliable Broadcast — Research Implementation

A C++17 implementation of Byzantine Reliable Broadcast (BRB) protocols with an adaptive committee-selection learning loop, orchestrated via a Go-based Docker test harness.

---

## Overview

This project implements and compares several BRB protocols under Byzantine faults. The system has three layers:

1. **C++ protocol layer** (`src/`) — processes running BRB variants over a salticidae `PeerNetwork`.
2. **Go test harness** (`test/`) — orchestrates Docker containers, verifies correctness, and collects logs.
3. **Learning loop** (`test/learn/`) — iteratively selects an optimistic committee using a pluggable ML algorithm, measuring latency across epochs.

---

## Prerequisites

- Docker and Docker Compose
- Go 1.21+
- Python 3.10+ with a virtual environment at `learning/.env` (for the learning loop)

The C++ code is compiled inside Docker; no local C++ toolchain is required.

---

## Other data
`bash das5/submit.sh --n 13 --f 3 --byz-nodes 1,2,3 --byz-type silent`

`bash das5/submit.sh --n 13 --f 3 --byz-nodes 1,2,3 --byz-type none --switch-epoch 10 --switched-byz-type equivocate --max-epochs 40 --time 00:05:00`

## Build

Initialize submodules:

```bash
git submodule update --init --recursive
```

---

## Running Integration Tests

From the `test/` directory:

```bash
go run . -config=configs/config.json
```

| Flag | Default | Description |
|------|---------|-------------|
| `-runs=N` | `3` | Number of parallel test runs |
| `-config=path` | `configs/config.json` | Path to JSON config file |
| `-out=dir` | `runs/` | Directory for log output |

Available configs in `test/configs/`:

| Config file | Protocol | Nodes | f | Notes |
|---|---|---|---|---|
| `config.json` | Classic Bracha | 4 | 1 | One equivocating Byzantine node |
| `config_streamlined.json` | Streamlined Bracha | 4 | 1 | Message-reduced variant |
| `config_optibrb.json` | OptiBRB | 7 | 1 | Optimistic BRB with committee |

### What the harness checks

After all containers finish, the harness verifies:
- All honest nodes either deliver the same message exactly once, or none deliver at all.
- If the broadcaster is Byzantine, no delivery is also acceptable.
- If consensus is enabled (`run_consensus: true`), all honest nodes must agree on the same per-epoch ordering of observations.

Logs are saved to `test/runs/<timestamp>/`.

---

## Protocol Modes

| Mode | Handler | Description |
|------|---------|-------------|
| 1 | `BrachaHandler` | Classic 3-phase BRB: SEND → ECHO → READY. Delivery after 2f+1 READYs. |
| 2 | `StreamlinedBrachaHandler` | Reduced-message variant. Pre-computed ECHO/Q-ECHO subsets; Q-ECHO phase replaces a full broadcast. |
| 3 | `OptiBRB` | Full optimistic BRB with committee-based fast path, queue-based recovery, and optional consensus. |

`node-0` is always the designated broadcaster (`BROADCASTER_NODE_ID` in `constants.h`).

---

## Config Format (Integration Tests)

```json
{
  "number_of_nodes": 7,
  "f": 1,
  "mode": 3,
  "byzantine_nodes": {"1": "equivocate", "3": "silent"},
  "number_of_messages": 3,
  "run_consensus": false,
  "committee": [1, 1, 1, 0, 0, 1, 1],
  "target_throughput": 7,
  "network": [
    null,
    {"delay_ms": 50, "jitter_ms": 0},
    null,
    null,
    null,
    null,
    null
  ]
}
```

| Field | Required | Description |
|---|---|---|
| `number_of_nodes` | yes | Total nodes (`n ≥ 3f+1`) |
| `f` | yes | Byzantine fault tolerance bound |
| `mode` | yes | Protocol (1=Bracha, 2=Streamlined, 3=OptiBRB) |
| `byzantine_nodes` | no | Map of node index → fault type |
| `number_of_messages` | no | Messages each node broadcasts (default: 1) |
| `run_consensus` | no | Enable consensus verification (default: false) |
| `committee` | no | Binary membership vector of length `n`; required for OptiBRB fast path |
| `target_throughput` | no | Messages/sec target (default: `n`) |
| `network` | no | Per-node emulated delay/jitter; `null` entries mean no emulation |

### Byzantine fault types

| Type | Behavior |
|---|---|
| `"none"` | Honest node |
| `"equivocate"` | Randomly sends the correct or a malicious message with 50% probability |
| `"silent"` | Drops all outgoing messages |
| `"slow:NNN"` | Adds NNN ms network delay (sets the `network` entry for that node) |

---

## Learning Loop

The learning loop (`test/learn/`) runs OptiBRB over multiple epochs, collects per-node observations (silence rates, latencies, equivocation counts), and uses an ML algorithm to update the committee membership after each epoch.

### Quick test

From `test/learn/`:

```bash
go run . -config=<path-to-experiment-json>
```

Example:

```bash
go run . -config=experiments/f_1_static_silent_seed_0/config.json
```

This runs the full learning loop defined by the experiment config: initializing the committee, running the protocol via Docker, collecting observations, invoking the Python learner, and iterating.

### Experiment config format

```json
{
  "f": 1,
  "n": 5,
  "mode": 3,
  "num_messages": 3,
  "target_throughput": 5,
  "learner_name": "final",
  "exploration_epochs": 10,
  "num_iterations": 30,
  "window_size": 20,
  "seed": 0,
  "switch_epoch": -1,
  "run_consensus": false,
  "byzantine_nodes": {"1": "silent"},
  "switched_byzantine_nodes": {},
  "network": [
    {"delay_ms": 50, "jitter_ms": 0},
    {"delay_ms": 50, "jitter_ms": 0},
    {"delay_ms": 50, "jitter_ms": 0},
    {"delay_ms": 50, "jitter_ms": 0},
    {"delay_ms": 50, "jitter_ms": 0}
  ]
}
```

| Field | Description |
|---|---|
| `n`, `f` | Total nodes and fault bound (`n ≥ 3f+1`) |
| `mode` | Protocol mode (typically 3 for OptiBRB) |
| `learner_name` | ML algorithm: `"final"`, `"boosted"`, `"ts"`, `"ridgerl"`, `"mahalanobis"` |
| `num_iterations` | Number of learning epochs |
| `exploration_epochs` | Epochs before the learner starts using collected data |
| `window_size` | How many recent epochs the learner considers |
| `switch_epoch` | Epoch at which `switched_byzantine_nodes` replaces `byzantine_nodes` (adaptive faults) |
| `throughput_sweep` | If set, runs a throughput sweep instead of a learning loop |
| `fixed_committee` | Override the initial committee; length must equal `n` |

After the loop completes, a latency-per-epoch summary plot is rendered via `learning/plot_summary.py`.

---

## Repository Structure

```
src/                    C++ protocol source
  main.cpp              Entry point; parses args, selects mode
  handler.h/cpp         Base Handler: networking, Byzantine behavior, logging
  message.h             All message types with salticidae serialization
  constants.h           Logging tags, defaults, timing constants
  protocols/
    BrachaHandler       Classic 3-phase BRB
    StreamlinedBrachaHandler  Reduced-message BRB
    OptiBRB             Full optimistic BRB with committee and consensus

test/                   Go test harness
  start.go              Orchestration (init → wait → collect)
  config.go             JSON config loading and validation
  nodes.go              Node creation with Docker subnet IPs
  docker.go             docker-compose file generation
  verify.go             Delivery and consensus correctness checks
  logs.go               Log parsing and rendering
  configs/              Ready-to-use config files

test/learn/             Learning loop driver
  main.go               Epoch loop, learner invocation, plot rendering
  experiments/          Saved experiment configs

learning/               Python ML algorithms and plotting scripts
```

---

## Key Implementation Details

- Each test run gets an isolated Docker network: subnet `172.{20+testID}.0.0/16`, ports `50000+testID*100+i`.
- A 5-second startup delay (`STARTUP_DELAY_US`) is required for salticidae peer connections to stabilize.
- Broadcast IDs have the format `nodeName:counter`, which the harness uses to attribute delivery to the correct broadcaster.
- Committee membership must satisfy `|committee| ≥ ceil((n+f+1)/2)`.
