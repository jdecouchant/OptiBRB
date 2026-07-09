"""Plot throughput and latency (P50, P95) vs offered input rate for OptiBRB, Bracha and Bonomi.

Scans das5_runs/{protocol}_{rate}_{n}_{f}_seed_{seed}/analysis/slurm_*.out files
produced by das5/analyze_results.py, aggregates throughput, p50 and p95 across
the seeds available for each (protocol, rate, f) point, and builds five figures,
each with one subplot per f value: (1) sustained delivered throughput vs input
rate, (2) P50 end-to-end latency vs input rate, (3) P95 end-to-end latency vs
input rate, (4) P50 latency vs delivered throughput, (5) P95 latency vs
delivered throughput (the classic latency-throughput curve: flat at low load,
vertical at capacity).

Reporting conventions (all three figures):
  - each point is the mean over the seeds available for that (protocol, rate, f);
  - error bars span the min-max range across seeds (with <= 3 seeds a std-dev
    would be noise; the full range is the honest spread);
  - points beyond saturation are kept and drawn like any other, as is standard
    in BFT evaluations: the curve shape carries the information (throughput
    diverging from the y = x diagonal in figure 1, the latency curve turning
    vertical / bending back in figure 3). Which points were saturated
    (analyzer verdict SATURATED in any seed) is printed to stdout for use in
    the figure captions — their p95 reflects queueing under overload, not
    steady state.

Usage:
    python plot_rate_sweep.py [--runs-dir das5_runs] [--n 13] [--out-dir das5_runs/plots]
"""

import argparse
import re
import sys
from pathlib import Path

import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter

# categorical slots 1 (blue), 8 (orange) and 5 (violet) of the validated
# reference palette; the trio passes CVD separation and 3:1 surface contrast
COLORS = {"optibrb": "#2a78d6", "bracha": "#eb6834", "bonomi": "#4a3aa7"}
MARKERS = {"optibrb": "o", "bracha": "s", "bonomi": "^"}
LABELS = {"optibrb": "OptiBRB", "bracha": "Bracha", "bonomi": "B-BRB"}
# Bracha (dashed) and Bonomi (dash-dot) are drawn on top of a thicker solid
# OptiBRB line so all series stay visible where the curves coincide (e.g.
# throughput == offered load).
LINESTYLES = {"optibrb": "-", "bracha": "--", "bonomi": "-."}
LINEWIDTHS = {"optibrb": 3, "bracha": 2, "bonomi": 2}

# Iteration order = draw order: the thick solid line first, thinner broken
# lines on top of it.
PROTOCOLS = ("optibrb", "bracha", "bonomi")

# Same font size as plot_reputation_scores.py (titles, labels, ticks, legend).
FONTSIZE = 14

DIR_RE = re.compile(r"^(optibrb|bracha|bonomi)_(\d+)_(\d+)_(\d+)_seed_(\d+)$")
# Prefer the THROUGHPUT line (deliveries while the client was sending / send
# window: equals offered load below saturation, capacity at saturation); fall
# back to the labels of older analyze_results.py versions.
THROUGHPUT_RES = [
    re.compile(r"THROUGHPUT:\s+([\d.]+)\s+msg/s"),
    re.compile(r"delivery-span throughput:\s+([\d.]+)\s+msg/s"),
    re.compile(r"sustained delivered throughput:\s+([\d.]+)\s+msg/s"),
]
P50_RE = re.compile(r"p50\s*:\s+([\d.]+)\s+ms")
P95_RE = re.compile(r"p95\s*:\s+([\d.]+)\s+ms")
# Saturation verdict from analyze_results.py's backlog check. Absent in older
# analysis outputs -> treated as not saturated.
VERDICT_RE = re.compile(r"verdict:\s*(SATURATED|not saturated)")


def parse_run(run_dir: Path) -> dict | None:
    """Return {throughput, p50, p95, saturated} parsed from the newest analysis slurm_*.out."""
    outs = sorted((run_dir / "analysis").glob("slurm_*.out"))
    if not outs:
        return None
    text = outs[-1].read_text()
    tput = None
    for rx in THROUGHPUT_RES:
        tput = rx.search(text)
        if tput:
            break
    p50 = P50_RE.search(text)
    p95 = P95_RE.search(text)
    if not (tput and p50 and p95):
        return None
    verdict = VERDICT_RE.search(text)
    saturated = bool(verdict) and verdict.group(1) == "SATURATED"
    return {"throughput": float(tput.group(1)), "p50": float(p50.group(1)),
            "p95": float(p95.group(1)), "saturated": saturated}


def collect(runs_dir: Path, n: int) -> dict:
    """Return {f: {protocol: [point, ...]}} sorted by rate.

    Each point aggregates all seeds found for that (protocol, rate, f):
      {rate, seeds, saturated,
       tput, tput_lo, tput_hi,   # mean / min / max over seeds
       p50, p50_lo, p50_hi,
       p95, p95_lo, p95_hi}
    A point is flagged saturated if any seed's run was saturated.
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
        tputs = [p["throughput"] for p in parsed_list]
        p50s = [p["p50"] for p in parsed_list]
        p95s = [p["p95"] for p in parsed_list]
        point = {
            "rate": rate,
            "seeds": len(parsed_list),
            "saturated": any(p["saturated"] for p in parsed_list),
            "tput": sum(tputs) / len(tputs),
            "tput_lo": min(tputs),
            "tput_hi": max(tputs),
            "p50": sum(p50s) / len(p50s),
            "p50_lo": min(p50s),
            "p50_hi": max(p50s),
            "p95": sum(p95s) / len(p95s),
            "p95_lo": min(p95s),
            "p95_hi": max(p95s),
        }
        data.setdefault(f, {}).setdefault(proto, []).append(point)
    for per_proto in data.values():
        for points in per_proto.values():
            points.sort(key=lambda pt: pt["rate"])
    return data


# 70000 -> "70k" on the rate/throughput axes
THOUSANDS_FMT = FuncFormatter(lambda x, _pos: f"{x / 1000:g}k" if abs(x) >= 1000 else f"{x:g}")


def style_axis(ax, f: int, xlabel: str):
    ax.set_title(f"f = {f}", color="#0b0b0b", fontsize=FONTSIZE)
    ax.set_xlabel(xlabel, color="#52514e", fontsize=FONTSIZE)
    ax.grid(True, color="#e1e0d9", linewidth=0.8)
    ax.set_axisbelow(True)
    for spine in ("top", "right"):
        ax.spines[spine].set_visible(False)
    for spine in ("left", "bottom"):
        ax.spines[spine].set_color("#c3c2b7")
    ax.tick_params(colors="#52514e", labelsize=FONTSIZE)
    ax.xaxis.set_major_formatter(THOUSANDS_FMT)


def draw_series(ax, points: list[dict], proto: str, xkey: str, ykey: str,
                xerr: bool = False):
    """Line + markers + min-max error bars."""
    xs = [pt[xkey] for pt in points]
    ys = [pt[ykey] for pt in points]
    yerr = [[pt[ykey] - pt[f"{ykey}_lo"] for pt in points],
            [pt[f"{ykey}_hi"] - pt[ykey] for pt in points]]
    xerr_vals = None
    if xerr:
        xerr_vals = [[pt[xkey] - pt[f"{xkey}_lo"] for pt in points],
                     [pt[f"{xkey}_hi"] - pt[xkey] for pt in points]]
    ax.errorbar(xs, ys, yerr=yerr, xerr=xerr_vals,
                marker=MARKERS[proto], markersize=6,
                linewidth=LINEWIDTHS[proto], linestyle=LINESTYLES[proto],
                color=COLORS[proto], capsize=3, elinewidth=1,
                label=LABELS[proto])


def print_saturated_points(data: dict) -> None:
    """List the beyond-capacity points so figure captions can name them."""
    saturated = [(f, proto, pt["rate"])
                 for f, per_proto in sorted(data.items())
                 for proto, points in sorted(per_proto.items())
                 for pt in points if pt["saturated"]]
    if not saturated:
        print("saturated points: none")
        return
    print("saturated points (offered > capacity; p95 there reflects overload queueing):")
    for f, proto, rate in saturated:
        print(f"  f={f} {LABELS[proto]} rate={rate}")


def plot_metric(data: dict, n: int, ykey: str, ylabel: str, out: Path,
                logy: bool = False, ideal_line: bool = False):
    fs = sorted(data)
    fig, axes = plt.subplots(1, len(fs), figsize=(5 * len(fs), 4.2), sharey=True)
    if len(fs) == 1:
        axes = [axes]
    for ax, f in zip(axes, fs):
        if ideal_line:
            # y = x reference: delivered throughput of an ideal system that
            # keeps up with the offered load. Divergence below it marks
            # saturation. Dotted gray so it can't be confused with the dashed
            # Bracha series; drawn first so the data sits on top.
            rates = [pt["rate"] for points in data[f].values() for pt in points]
            lo, hi = min(rates), max(rates)
            ax.plot([lo, hi], [lo, hi], color="#a8a7a0", linewidth=1,
                    linestyle="--", label="y = x (ideal)")
        for proto in PROTOCOLS:
            points = data[f].get(proto, [])
            if not points:
                continue
            draw_series(ax, points, proto, "rate", ykey)
        if logy:
            ax.set_yscale("log")
        style_axis(ax, f, "Input rate (msg/s)")
        if ykey == "tput":
            ax.yaxis.set_major_formatter(THOUSANDS_FMT)
    axes[0].set_ylabel(ylabel, color="#52514e", fontsize=FONTSIZE)
    axes[0].legend(frameon=False, fontsize=FONTSIZE)
    fig.tight_layout()
    fig.savefig(out, dpi=150)
    print(f"Wrote {out}")


def plot_latency_vs_throughput(data: dict, n: int, ykey: str, ylabel: str, out: Path):
    """Latency (ykey: p50 or p95) vs delivered throughput, points ordered by offered rate.

    Below capacity the curve is the steady-state latency at that throughput;
    at capacity it turns vertical (the hockey stick) and may bend back in x
    when capacity degrades under overload — that is real and kept, per the
    standard BFT-evaluation presentation. The latency of beyond-capacity points
    reflects overload queueing, not steady state; say so in the caption
    (print_saturated_points lists them).
    """
    fs = sorted(data)
    fig, axes = plt.subplots(1, len(fs), figsize=(5 * len(fs), 4.2), sharey=True)
    if len(fs) == 1:
        axes = [axes]
    for ax, f in zip(axes, fs):
        for proto in PROTOCOLS:
            points = data[f].get(proto, [])  # sorted by offered rate
            if not points:
                continue
            # Line through all points in offered-rate order (the curve may bend
            # back in x when capacity degrades under overload — that is real).
            draw_series(ax, points, proto, "tput", ykey, xerr=True)
        ax.set_yscale("log")
        style_axis(ax, f, "Delivered throughput (msg/s)")
    axes[0].set_ylabel(ylabel, color="#52514e", fontsize=FONTSIZE)
    axes[0].legend(frameon=False, fontsize=FONTSIZE)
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
    print_saturated_points(data)
    plot_metric(data, args.n, "tput", "Delivered throughput (msg/s)", out_dir / "throughput_vs_rate.pdf",
                ideal_line=True)
    plot_metric(data, args.n, "p50", "P50 latency (ms)", out_dir / "p50_vs_rate.pdf", logy=True)
    plot_metric(data, args.n, "p95", "P95 latency (ms)", out_dir / "p95_vs_rate.pdf", logy=True)
    plot_latency_vs_throughput(data, args.n, "p50", "P50 latency (ms)",
                                out_dir / "p50_vs_throughput.pdf")
    plot_latency_vs_throughput(data, args.n, "p95", "P95 latency (ms)",
                                out_dir / "p95_vs_throughput.pdf")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
