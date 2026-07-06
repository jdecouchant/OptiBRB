"""Plot throughput and P95 latency vs offered input rate for OptiBRB vs Bracha.

Scans das5_runs/{protocol}_{rate}_{n}_{f}_seed_{seed}/analysis/slurm_*.out files
produced by das5/analyze_results.py, averages throughput and p95 across the
seeds available for each (protocol, rate, f) point, and builds three figures,
each with one subplot per f value: (1) sustained delivered throughput vs input
rate, (2) P95 end-to-end latency vs input rate, (3) P95 latency vs delivered
throughput (the classic latency–throughput curve: flat at low load, vertical at
capacity). In figure 3 runs whose offered load exceeded capacity (analyzer
verdict SATURATED in any seed) are drawn as hollow markers: their latency
reflects run duration, not the protocol.

Usage:
    python plot_rate_sweep.py [--runs-dir das5_runs] [--n 13] [--out-dir das5_runs/plots]
"""

import argparse
import re
import sys
from pathlib import Path

import matplotlib.pyplot as plt

# categorical slots 1 (blue) and 8 (orange) of the validated reference palette
COLORS = {"optibrb": "#2a78d6", "bracha": "#eb6834"}
MARKERS = {"optibrb": "o", "bracha": "s"}
LABELS = {"optibrb": "OptiBRB", "bracha": "Bracha"}
# Bracha is drawn dashed on top of a thicker solid OptiBRB line so both series
# stay visible where the curves coincide (e.g. throughput == offered load).
LINESTYLES = {"optibrb": "-", "bracha": "--"}
LINEWIDTHS = {"optibrb": 3, "bracha": 2}

DIR_RE = re.compile(r"^(optibrb|bracha)_(\d+)_(\d+)_(\d+)_seed_(\d+)$")
# Prefer the THROUGHPUT line (deliveries while the client was sending / send
# window: equals offered load below saturation, capacity at saturation); fall
# back to the labels of older analyze_results.py versions.
THROUGHPUT_RES = [
    re.compile(r"THROUGHPUT:\s+([\d.]+)\s+msg/s"),
    re.compile(r"delivery-span throughput:\s+([\d.]+)\s+msg/s"),
    re.compile(r"sustained delivered throughput:\s+([\d.]+)\s+msg/s"),
]
P95_RE = re.compile(r"p95\s*:\s+([\d.]+)\s+ms")
# Saturation verdict from analyze_results.py's backlog check. Absent in older
# analysis outputs -> treated as not saturated.
VERDICT_RE = re.compile(r"verdict:\s*(SATURATED|not saturated)")


def parse_run(run_dir: Path) -> dict | None:
    """Return {throughput, p95, saturated} parsed from the newest analysis slurm_*.out."""
    outs = sorted((run_dir / "analysis").glob("slurm_*.out"))
    if not outs:
        return None
    text = outs[-1].read_text()
    tput = None
    for rx in THROUGHPUT_RES:
        tput = rx.search(text)
        if tput:
            break
    p95 = P95_RE.search(text)
    if not (tput and p95):
        return None
    verdict = VERDICT_RE.search(text)
    saturated = bool(verdict) and verdict.group(1) == "SATURATED"
    return {"throughput": float(tput.group(1)), "p95": float(p95.group(1)),
            "saturated": saturated}


def collect(runs_dir: Path, n: int) -> dict:
    """Return {f: {protocol: [(rate, throughput, p95, saturated), ...]}} sorted by rate.

    Each point is the mean over all seeds found for that (protocol, rate, f);
    it is flagged saturated if any seed's run was saturated.
    """
    # {(f, proto, rate): [parsed per seed, ...]}
    runs: dict[tuple, list[dict]] = {}
    for run_dir in sorted(runs_dir.iterdir()):
        m = DIR_RE.match(run_dir.name)
        if not m or int(m.group(3)) != n:
            continue
        proto, rate, f = m.group(1), int(m.group(2)), int(m.group(4))
        parsed = parse_run(run_dir)
        if parsed is None:
            print(f"warning: no parsable analysis output in {run_dir}", file=sys.stderr)
            continue
        runs.setdefault((f, proto, rate), []).append(parsed)

    seed_counts = {len(v) for v in runs.values()}
    if len(seed_counts) > 1:
        print(f"note: uneven seed coverage across points ({sorted(seed_counts)} "
              "runs per point); each point is the mean of its available seeds",
              file=sys.stderr)

    data: dict[int, dict[str, list]] = {}
    for (f, proto, rate), parsed_list in runs.items():
        tput = sum(p["throughput"] for p in parsed_list) / len(parsed_list)
        p95 = sum(p["p95"] for p in parsed_list) / len(parsed_list)
        saturated = any(p["saturated"] for p in parsed_list)
        data.setdefault(f, {}).setdefault(proto, []).append((rate, tput, p95, saturated))
    for per_proto in data.values():
        for points in per_proto.values():
            points.sort()
    return data


def style_axis(ax, f: int, xlabel: str):
    ax.set_title(f"f = {f}", color="#0b0b0b")
    ax.set_xlabel(xlabel, color="#52514e")
    ax.grid(True, color="#e1e0d9", linewidth=0.8)
    ax.set_axisbelow(True)
    for spine in ("top", "right"):
        ax.spines[spine].set_visible(False)
    for spine in ("left", "bottom"):
        ax.spines[spine].set_color("#c3c2b7")
    ax.tick_params(colors="#52514e")


def plot_metric(data: dict, n: int, value_idx: int, ylabel: str, title: str, out: Path,
                logy: bool = False):
    fs = sorted(data)
    fig, axes = plt.subplots(1, len(fs), figsize=(5 * len(fs), 4.2), sharey=True)
    if len(fs) == 1:
        axes = [axes]
    for ax, f in zip(axes, fs):
        for proto in ("optibrb", "bracha"):
            points = data[f].get(proto, [])
            if not points:
                continue
            rates = [p[0] for p in points]
            values = [p[value_idx] for p in points]
            ax.plot(rates, values, marker=MARKERS[proto], markersize=6,
                    linewidth=LINEWIDTHS[proto], linestyle=LINESTYLES[proto],
                    color=COLORS[proto], label=LABELS[proto])
        if logy:
            ax.set_yscale("log")
        style_axis(ax, f, "Input rate (msg/s)")
    axes[0].set_ylabel(ylabel, color="#52514e")
    axes[0].legend(frameon=False)
    fig.suptitle(f"{title}  (n = {n})", color="#0b0b0b")
    fig.tight_layout()
    fig.savefig(out, dpi=150)
    print(f"Wrote {out}")


def plot_latency_vs_throughput(data: dict, n: int, out: Path):
    """P95 latency vs delivered throughput, points ordered by offered rate.

    Below capacity the curve is the steady-state latency at that throughput;
    at capacity it turns vertical (the hockey stick). Saturated runs are drawn
    with hollow markers because their p95 grows with run duration and is not a
    steady-state quantity — they only mark where the capacity asymptote is.
    """
    fs = sorted(data)
    fig, axes = plt.subplots(1, len(fs), figsize=(5 * len(fs), 4.2), sharey=True)
    if len(fs) == 1:
        axes = [axes]
    for ax, f in zip(axes, fs):
        for proto in ("optibrb", "bracha"):
            points = data[f].get(proto, [])  # sorted by offered rate
            if not points:
                continue
            tputs = [p[1] for p in points]
            p95s = [p[2] for p in points]
            # Line through all points in offered-rate order (the curve may bend
            # back in x when capacity degrades under overload — that is real).
            ax.plot(tputs, p95s, linewidth=LINEWIDTHS[proto],
                    linestyle=LINESTYLES[proto], color=COLORS[proto],
                    label=LABELS[proto])
            for _, tput, p95, saturated in points:
                ax.plot(tput, p95, marker=MARKERS[proto], markersize=6,
                        linestyle="none", color=COLORS[proto],
                        markerfacecolor="white" if saturated else COLORS[proto],
                        markeredgecolor=COLORS[proto], markeredgewidth=1.5)
        ax.set_yscale("log")
        style_axis(ax, f, "Delivered throughput (msg/s)")
    axes[0].set_ylabel("P95 latency (ms, log scale)", color="#52514e")
    handles, labels = axes[0].get_legend_handles_labels()
    handles.append(plt.Line2D([], [], marker="o", linestyle="none",
                              color="#52514e", markerfacecolor="white",
                              markeredgewidth=1.5, markersize=6))
    labels.append("hollow: saturated (offered > capacity)")
    axes[0].legend(handles, labels, frameon=False)
    fig.suptitle(f"P95 latency vs delivered throughput  (n = {n})", color="#0b0b0b")
    fig.tight_layout()
    fig.savefig(out, dpi=150)
    print(f"Wrote {out}")


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--runs-dir", type=Path, default=Path("das5_runs"))
    ap.add_argument("--n", type=int, default=13)
    ap.add_argument("--out-dir", type=Path, default=None,
                    help="output directory (default: <runs-dir>/plots)")
    args = ap.parse_args(argv)

    data = collect(args.runs_dir, args.n)
    if not data:
        sys.exit(f"no runs matching *_{args.n}_* with analysis output in {args.runs_dir}")

    out_dir = args.out_dir or args.runs_dir / "plots"
    out_dir.mkdir(parents=True, exist_ok=True)
    plot_metric(data, args.n, 1, "Delivered throughput (msg/s)",
                "Throughput vs input rate", out_dir / "throughput_vs_rate.pdf")
    plot_metric(data, args.n, 2, "P95 latency (ms, log scale)",
                "P95 latency vs input rate", out_dir / "p95_vs_rate.pdf", logy=True)
    plot_latency_vs_throughput(data, args.n, out_dir / "p95_vs_throughput.pdf")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
