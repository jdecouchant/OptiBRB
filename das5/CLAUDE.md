# CLAUDE.md — `das5/`

Scripts for building and running OptiBRB experiments on the **DAS5** cluster
(SLURM-managed). DAS5's `$HOME` and the project tree live on shared NFS, so the
login node and all compute nodes see the same files — this is how logs,
committee files, and the learner exchange data across nodes.

## The normal workflow

```bash
# 1. Build once on the LOGIN node (not inside a job):
bash das5/build.sh

# 2. Submit an experiment (prints "Submitted batch job <id>"):
bash das5/submit.sh --n 13 --f 3 --byz-nodes 1,2,3 --byz-type silent --time 00:15:00

# 3. Inspect results under das5_runs/<id>/ (see "Run directory layout").

# 4. (optional) Post-process throughput/latency:
bash das5/submit_analysis.sh das5_runs/<id> --csv
```

## Files

- **`build.sh`** — Builds the `build/main` binary natively on DAS5. Run once
  from the login node. Builds deps in order: libuv (from source if not
  system-wide) → salticidae → libhotstuff (+secp256k1) → the main binary.
  Deps install to `$DEPS_PREFIX` (default `$HOME/optibrb_deps`). Each step is
  skipped if its artifact already exists, so re-running is cheap.
  - salticidae and libhotstuff **must** be in-source builds (their generated
    `config.h` / secp256k1 submodule are resolved relative to the source tree).
  - Prints the runtime `LD_LIBRARY_PATH` at the end; `launch.sh` reconstructs
    the same path, so you normally don't need to copy it.

- **`submit.sh`** — User-facing entry point. Parses `--`flags, validates them
  (`n >= 3f+1`, valid byz types, switch-epoch sanity), exports them as
  `OPTIBRB_*` env vars, and `sbatch`es `launch.sh` with `--nodes=2*N+1`
  (1 controller + N replicas + N clients). **This is the only script you normally invoke for a
  run.** Run `bash das5/submit.sh --help` for the full flag list. Key flags:
  - `--n` / `--f` — replicas / max Byzantine faults.
  - `--byz-nodes i,j,...` `--byz-type none|silent|equivocate|slow:NNN` — which
    replicas misbehave and how.
  - `--switch-epoch E` / `--switched-byz-type T` — adaptive fault: faulty nodes
    change behavior after epoch E (tests reputation adaptation).
  - `--desired-rate M` — target total msg/s across all clients (throughput
    tests); 0 = default 1 msg/s per client.
  - `--send-duration S` — seconds each client offers load before it stops
    sending (0 = whole run). Set this for throughput tests so all in-flight
    messages can BRB-deliver before the run's wall-clock ends.
  - `--max-epochs`, `--seed`, `--window-size`, `--drift-detection` — learner knobs.
  - `--time HH:MM:SS` — SLURM wall-clock limit.

- **`launch.sh`** — The SLURM batch script (don't call directly; `submit.sh`
  does). Runs on the first allocated node. It:
  1. Reads config from `OPTIBRB_*` env (with hardcoded fallbacks for a bare
     `sbatch das5/launch.sh`).
  2. Resolves hostnames from `$SLURM_NODELIST`; the first node (where SLURM
     runs the batch script) is dedicated to the epoch controller/learner, the
     next N = replicas, the last N = clients. Keeping the controller off the
     replica hosts matters at high rates: its per-epoch log scraping and
     python learner otherwise steal CPU from replica node-0.
  3. Generates the epoch-0 committee and writes one growing
     `committees_p_<i>.txt` per process (line index == epoch). Clients poll
     these always-existing files to learn each epoch's committee — the
     "one growing file" design avoids NFS negative-lookup caching that used to
     stall epoch advances ~30s.
  4. `srun`s each replica (2 CPU / 2 GB, mode 3 = OptiBRB) and each client
     (1 CPU / 1 GB, mode 4), saving each replica's `srun` PID + host for signalling.
  5. Runs `run_epochs.sh` inline to drive the epoch loop, then kills everything.

- **`run_epochs.sh`** — The learning controller, run inline by `launch.sh` on
  the login/submit node. Per epoch it: waits for all N replicas to report the
  epoch (via `node-*_obs.csv`), extracts observations + `[LATENCY]` lines +
  the committee config, optionally fires the adaptive byz switch (writes a
  `.byz_switch` file and sends `SIGUSR1` to the replica's `srun` PID), runs
  `learning/final_learning.py`, then appends each process's suggested next
  committee as a new line in `committees_p_<i>.txt`.

- **`kill.sh <jobid>`** — `scancel <jobid>`. SLURM tears down all `srun`
  steps automatically.

- **`analyze_results.py`** — Stdlib-only **post-processing** over a run's logs
  (works during or after a run, since logs persist on NFS). Computes:
  - **THROUGHPUT** — one number: a replica's deliveries *while the client was
    still sending*, divided by the send window (median across honest replicas).
    Equals the offered load below saturation; equals the sustained capacity at
    saturation (the post-send drain is excluded — it runs unrealistically fast
    once clients stop competing for CPU/network). A separate "message loss"
    line reports in-window sends that were never delivered at all.
  - **Saturation check** — sent-minus-delivered backlog over time; tells you
    whether the measured rate is offered load or the system's capacity.
  - **End-to-end latency** — client `[BROADCAST]` → replica deliver, as
    p50/p90/p95/p99/mean/max. Falls back to replica-side `[LATENCY]` lines for
    old runs with no client broadcast timestamps.
  - Run directly: `python3 das5/analyze_results.py das5_runs/<id> --csv`.

- **`submit_analysis.sh`** — Submits `analyze_results.py` as a 1-node SLURM job
  (the login node shouldn't run heavy parsing). Forwards all args verbatim to
  the python script; SLURM resources are set via env vars (`ANALYSIS_TIME`,
  `ANALYSIS_MEM`, `ANALYSIS_CPUS`) so they don't clash with analysis flags.
  Output lands in `<run_dir>/analysis/slurm_<jobid>.out`.

## Run directory layout (`das5_runs/<job_id>/`)

```
<id>_optibrb.out                 SLURM stdout of launch.sh + controller (start here for debugging)
logs/
  node-<i>.log                   replica log: deliveries, [LATENCY], protocol trace
  node-<i>_obs.csv               per-epoch behavior observations (drives the learner)
  node-<i>.srun_pid / .host      for SIGUSR1 byz-switch signalling
  client-<i>.log                 client log: [BROADCAST] send timestamps
committee/
  committees_p_<i>.txt           growing committee file, one line per epoch
learning/
  observations_<epoch>/          per-node obs rows for that epoch
  latency_<epoch>.csv, config_<epoch>.csv
  trust_scores.csv               reputation per process
analysis/                        analyze_results.py output (if run)
```

## Conventions / gotchas

- `build.sh` runs on the **login node**; `submit.sh` schedules the actual job —
  never run the binary on the login node.
- Allocation is always `2*N+1` nodes (1 controller + replicas + one client
  each); `submit.sh` enforces `n >= 3f+1`.
- The `learning/.env/bin/python3` venv (Python 3.10) is used for the learner;
  `final_learning.py` lives in `learning/`, not here.
- Throughput numbers are only trustworthy from the **client-send-time** path —
  prefer runs whose client logs contain `[BROADCAST]` lines.
