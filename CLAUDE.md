# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

Research implementation of Byzantine Reliable Broadcast (BRB) protocols in C++17, with a Go-based integration test harness that orchestrates Docker containers.

## Build & Run

The project builds inside Docker — there is no local CMake/Makefile. The Dockerfile (`docker/Dockerfile`) compiles all C++ sources with g++ against the salticidae networking library.

**Run integration tests** (requires Docker running):
```bash
cd test
go run . -runs=1 -config=configs/config.json        # Classic Bracha
go run . -runs=1 -config=configs/config_streamlined.json  # Streamlined Bracha
go run . -runs=1 -config=configs/config_optimistic_brb.json  # Optimistic BRB
```

Flags: `-runs=N` (parallel test runs, default 3), `-config=path` (config file), `-out=dir` (log output, default `runs/`).

**Rebuild containers only** (useful when iterating on C++ code):
```bash
cd test && docker-compose -f docker-compose.t0.yml build
```

## Architecture

### C++ Protocol Layer (`src/`)

- **`main.cpp`** — Entry point. Parses CLI args (`name mode is_byzantine listen_addr listen_port f [peers...]`), instantiates the protocol handler based on `mode`.
- **`handler.h/cpp`** — Base `Handler` class managing salticidae `PeerNetwork`, peer mappings, message logging, and Byzantine behavior (50% random message corruption).
- **`message.h`** — All message types with salticidae serialization. Each message carries a `Payload {sender, message, broadcast_id}`.
- **`constants.h`** — Logging tags, default messages (`"My message."`, `"ATTACK!"`), timing constants.

### Protocol Modes

| Mode | Handler | Description |
|------|---------|-------------|
| 1 | `BrachaHandler` | Classic 3-phase (SEND→ECHO→READY) reliable broadcast |
| 2 | `StreamlinedBrachaHandler` | Reduced-message variant with pre-computed peer subsets and Q-ECHO phase |
| 3 | `OptimisticBRBNaive` | Naive optimistic BRB |
| 4 | `OptimisticBRB` | Full optimistic BRB with queue-based recovery |

All protocols track state per `tuple<sender, message, broadcast_id>` and deliver after collecting threshold counts of phase messages (thresholds based on `n` and `f`).

### Go Test Harness (`test/`)

- **`start.go`** — Orchestration: 3 phases (init containers → wait for results → collect logs/cleanup).
- **`config.go`** — JSON config loading with validation (`n ≥ 3f+1`, `|byzantine_nodes| ≤ f`).
- **`nodes.go`** — Node creation with subnet IPs (`172.{20+testID}.0.{10+i}`).
- **`docker.go`** — `text/template`-based docker-compose generation.
- **`verify.go`** — Assertions: all nodes deliver same message exactly once, or none deliver if broadcaster is Byzantine.
- **`logs.go`** — Parses container logs by broadcast ID and phase, renders formatted output via `text/template`.

### Key Conventions

- **Node-0 is always the broadcaster** (`BROADCASTER_NODE_ID = "node-0"` in `constants.h`).
- Each test run gets isolated Docker networking: subnet `172.{20+testID}.0.0/16`, ports `50000+testID*100+i`.
- Test logs are saved to `test/runs/<timestamp>/test_<id>.ans`.
- The salticidae library (git submodule at `salticidae/`) requires a 5-second startup delay before peers are connected.

## Config Format

```json
{
  "number_of_nodes": 4,
  "f": 1,
  "mode": 1,
  "byzantine_nodes": [1]
}
```

`mode` maps to the protocol handler table above. `byzantine_nodes` is a list of node indices (0-based).
