## How to run the tests

- **Dependencies**: Docker, Docker Compose, Go (for the test harness).
- **Run the tests**:
  - `git submodule update --init --recursive`
  - `cd test`
  - `go run .` (or `go run . -runs=N -config=configs/config.json`)
- **What happens**:
  - The Go harness generates one docker‑compose file per run, starts `n` containers running `./main`, waits up to \(30s\), then inspects container logs.
  - For each run it checks that:
    - all nodes either deliver exactly one message or none do;
    - no node delivers more than once;
    - if all deliver, they all deliver the **same** value;
    - in some configs (e.g. Byzantine broadcaster), it allows the case where no node delivers.

Configs in `test/configs` select the protocol and fault pattern:
- **`config.json`**: classic Bracha broadcast, 4 nodes, \(f = 1\), one Byzantine node.
- **`config_streamlined.json`**: uses streamlined BRB variant, same config as before.

The test output is a per‑run PASS/FAIL summary plus a log file under `test/runs/<timestamp>/test_<id>.log` with raw container logs.

## What the implementation does

- **main.cpp**:
  - Starts a process as either **Bracha** or **StreamlinedBracha** (`mode`), with a fixed fault bound \(f\) and an explicit peer list (`name,ip:port`).
  - Each process runs a `Handler` over Salticidae’s `PeerNetwork`, one handler per protocol variant.

### BrachaHandler.cpp (classic Bracha reliable broadcast)

- **SEND phase**:
  - `node-0` is the designated broadcaster and calls `init_broadcast()`.
  - It sends a `<SEND, v>` to **all** peers and locally invokes `handle_send`.
- **ECHO phase** (`handle_send` / `handle_echo`):
  - On `<SEND, v>` a node sends `<ECHO, v>` to **all** peers and records that it has echoed.
  - A node that has collected at least \(\lceil (n + f + 1)/2 \rceil\) distinct ECHOs for a sender and has not yet sent READY, sends `<READY, v>` to all and counts itself as READY.
- **READY phase and delivery** (`handle_ready`):
  - On receiving at least \(f+1\) READYs for a sender, a node (if it has not already) broadcasts READY to all and marks itself READY.
  - When a node has at least \(2f+1\) READYs for a sender and has not delivered before, it **delivers** `v` once and records the delivery.
  - All state (ECHOs, READYs, delivered set) is keyed by the logical sender, so multiple broadcasts by different senders can coexist.

### StreamlinedBrachaHandler.cpp (message‑reduced variant)

- **Structured subsets**:
  - Nodes sort the global node list and pre‑compute:
    - a subset of size \(2f+1\) for ECHO/READY targets;
    - a subset of size \(3f+1\) for Q‑ECHO targets.
- **SEND phase** (`init_broadcast` / `handle_send`):
  - The broadcaster does **not** send SEND to all nodes: it selects a subset of size \(Q+f\), where \(Q = \lceil (n+f+1)/2 \rceil\).
  - On `<SEND, v>`, a node sends `<ECHO, v>` only to its \(2f+1\) ECHO targets and locally processes its own ECHO.
- **Q‑ECHO phase** (`handle_echo` / `handle_q_echo`):
  - After collecting at least \(\lceil (n+f+1)/2 \rceil\) ECHOs for a sender, a node sends `<Q‑ECHO, v>` to its \(3f+1\) Q‑ECHO targets and processes its own Q‑ECHO locally.
  - On Q‑ECHO, it tracks distinct senders; after \(f+1\) Q‑ECHOs it sends READY to **all** nodes.
- **READY phase and delivery** (`handle_ready`):
  - The READY logic matches Bracha’s: after \(f+1\) READYs, it rebroadcasts READY; after \(2f+1\) READYs, it delivers once.
