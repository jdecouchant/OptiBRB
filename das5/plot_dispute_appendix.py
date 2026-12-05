#!/usr/bin/env python3
"""Appendix figures for selective omission and dispute control (paper appendix).

Reads das5_runs-style folders (only summary/, analysis/committee_usage.txt and
disputes.txt = the controller's "[dispute] epoch ..." lines are needed):

  sel_f3_{off,dc2,dcx}/optibrb_10000_13_3_selective-<P>_seed_<s>/
  rot{50_off,50_dcx,100_dcx}/optibrb_10000_13_3_selective-1.0_seed_0/
  async_{part,delay,}_dcx/optibrb_10000_13_3_<type>-to-none-at8_seed_<s>/

Writes into --out:
  sel_prob_sweep.pdf    steady-state throughput, P95 and committee inclusion
                        vs drop probability (mean over seeds, min-max bars)
  sel_timeline.pdf      P=1.0, seed 0: per-window throughput / P95 and
                        per-epoch inclusion of victims and attackers
  dispute_rotation.pdf  rotating victim sets (every 50 s / 100 s)
  dispute_async.pdf     correct-but-late processes (transient asynchrony)

Attackers are processes 1-3, victims 4-6 (OPTIBRB_VICTIMS=4,5,6) unless the
victim sets rotate. Inclusion = share of the epoch's broadcasts whose
optimistic send committee (S_send^opt) contains the process; the epoch's
broadcast count is the largest S_send^rec count (recovery sets contain every
non-excluded process).

Usage: plot_dispute_appendix.py <runs_root> --out <dir>
"""
import argparse
import csv
import glob
import math
import os
import re
import statistics as st

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter

FONTSIZE = 9
plt.rcParams.update({"font.size": FONTSIZE, "axes.titlesize": FONTSIZE,
                     "legend.fontsize": FONTSIZE - 1, "pdf.fonttype": 42})
THOUSANDS = FuncFormatter(lambda x, _p: f"{x / 1000:g}k" if abs(x) >= 1000 else f"{x:g}")
PLAIN = FuncFormatter(lambda y, _p: f"{y:g}")
GRID = dict(color="#e4e4e4", lw=0.6, zorder=0)

# Dispute-control configurations (same color in every figure).
CONF = {
    "off": dict(label="no dispute control", color="#eb6834", ls="--", marker="s"),
    "dc2": dict(label="dispute control", color="#2a78d6", ls="-", marker="o"),
    "dcx": dict(label="dispute control, $K=5$", color="#4a3aa7", ls="-.", marker="^"),
}
ATTACKERS = [1, 2, 3]
VICTIMS = [4, 5, 6]
OTHERS = [0, 7, 8, 9, 10, 11, 12]
RATE = 10000
STEADY_FROM_S = 150      # windows starting here or later = steady state
STEADY_FROM_EPOCH = 15


# ---------------------------------------------------------------- loading
def load_windows(run):
    path = os.path.join(run, "summary", "windows_10s.csv")
    if not os.path.exists(path):
        return None
    with open(path) as fh:
        rows = [{k: float(v) if v not in ("", "nan") else math.nan for k, v in r.items()}
                for r in csv.DictReader(fh)]
    rows.sort(key=lambda r: r["t_start_s"])
    # Keep the windows in which the client was sending (drop the drain tail).
    sending = [r for r in rows if r["offered_msg_s"] > 0.5 * RATE]
    if sending:
        last = sending[-1]["t_start_s"]
        rows = [r for r in rows if r["t_start_s"] <= last]
    return rows


def load_inclusion(run):
    """{epoch: {process: share of broadcasts with process in S_send^opt}}"""
    path = os.path.join(run, "analysis", "committee_usage.txt")
    if not os.path.exists(path):
        return None
    out, epoch, rows = {}, None, {}

    def flush():
        if epoch is not None and rows:
            b = max(r[1] for r in rows.values())
            if b > 0:
                out[epoch] = {p: r[0] / b for p, r in rows.items()}

    with open(path) as fh:
        for line in fh:
            m = re.match(r"=== epoch=(\d+) ===", line)
            if m:
                flush()
                epoch, rows = int(m.group(1)), {}
                continue
            f = line.split()
            if len(f) == 8 and f[0].isdigit():
                rows[int(f[0])] = (int(f[1]), int(f[2]))   # s_send_opt, s_send_rec
    flush()
    return out


def load_disputes(run):
    """{epoch: (pairs, excluded list)}"""
    path = os.path.join(run, "disputes.txt")
    if not os.path.exists(path):
        path = os.path.join(run, "controller.log")
    out = {}
    if not os.path.exists(path):
        return out
    for line in open(path, errors="replace"):
        m = re.match(r"\[dispute\] epoch (\d+): pairs=(\d+) .*excluded=\[([^\]]*)\]", line)
        if m:
            exc = [int(x) for x in m.group(3).split(",") if x.strip()]
            out[int(m.group(1))] = (int(m.group(2)), exc)
    return out


def runs_of(root, tag, pattern):
    return sorted(glob.glob(os.path.join(root, tag, pattern)))


def mean_of(inc, procs, epochs):
    vals = [inc[e][p] for e in epochs if e in inc for p in procs if p in inc[e]]
    return st.mean(vals) if vals else math.nan


def finish(ax, xlabel=None):
    ax.grid(True, **GRID)
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    if xlabel:
        ax.set_xlabel(xlabel)


def save(fig, out, name):
    fig.savefig(os.path.join(out, name + ".pdf"), bbox_inches="tight")
    fig.savefig(os.path.join(out, name + ".png"), dpi=160, bbox_inches="tight")
    plt.close(fig)
    print("wrote", os.path.join(out, name + ".pdf"))


# ---------------------------------------------------------------- figure 1
def fig_sweep(root, out):
    """Steady-state metrics vs drop probability."""
    data = {}   # conf -> P -> list of per-seed dicts
    for conf in CONF:
        for run in runs_of(root, f"sel_f3_{conf}", "optibrb_10000_13_3_selective-*_seed_*"):
            p = float(re.search(r"selective-([0-9.]+)_seed", run).group(1))
            w, inc = load_windows(run), load_inclusion(run)
            if not w or not inc:
                continue
            steady = [r for r in w if r["t_start_s"] >= STEADY_FROM_S]
            last_e = max(inc)
            eps = [e for e in inc if e >= STEADY_FROM_EPOCH and e < last_e]
            data.setdefault(conf, {}).setdefault(p, []).append(dict(
                thr=st.mean(r["throughput_msg_s"] for r in steady),
                p50=st.median(r["p50_ms"] for r in steady),
                p95=st.median(r["p95_ms"] for r in steady),
                vic=mean_of(inc, VICTIMS, eps),
                att=mean_of(inc, ATTACKERS, eps)))
    if not data:
        print("sweep: no data"); return
    fig, axes = plt.subplots(3, 1, figsize=(3.5, 4.8), sharex=True, constrained_layout=True)

    def series(ax, key, conf, **kw):
        ps = sorted(data.get(conf, {}))
        if not ps:
            return
        m = [st.mean(d[key] for d in data[conf][p]) for p in ps]
        lo = [m_ - min(d[key] for d in data[conf][p]) for m_, p in zip(m, ps)]
        hi = [max(d[key] for d in data[conf][p]) - m_ for m_, p in zip(m, ps)]
        c = CONF[conf]
        ax.errorbar(ps, m, yerr=[lo, hi], color=kw.pop("color", c["color"]),
                    ls=kw.pop("ls", c["ls"]), marker=kw.pop("marker", c["marker"]),
                    ms=4, lw=1.4, capsize=2, mec="white", mew=0.6, **kw)

    ax = axes[0]
    for conf in CONF:
        series(ax, "thr", conf, label=CONF[conf]["label"])
    ax.axhline(RATE, color="#8a8a8a", lw=1, ls=":", zorder=1)
    ax.set_ylabel("Throughput\n(msg/s)")
    ax.yaxis.set_major_formatter(THOUSANDS)
    ax.set_title("(a) throughput")
    ax = axes[1]
    for conf in CONF:
        series(ax, "p95", conf)
    ax.set_yscale("log")
    ax.yaxis.set_major_formatter(PLAIN)
    ax.set_ylabel("P95 latency\n(ms)")
    ax.set_title("(b) P95 latency")
    ax = axes[2]
    for conf in CONF:
        series(ax, "vic", conf)
        series(ax, "att", conf, marker="x", ls=":", alpha=0.8)
    ax.set_ylim(-0.03, 1.03)
    ax.set_ylabel("Inclusion")
    ax.set_title("(c) inclusion: victims (solid), attackers (dotted)")
    for ax in axes:
        finish(ax)
        ax.set_xticks([0, 0.2, 0.4, 0.6, 0.8, 1.0])
    axes[-1].set_xlabel("Drop probability $P$")
    for ax in axes:
        t = ax.get_title()
        ax.set_title("")
        ax.set_title(t, loc="left")
    fig.legend(*axes[0].get_legend_handles_labels(), loc="lower center",
               bbox_to_anchor=(0.5, 1.0), ncol=2, frameon=False)
    n = {c: {p: len(v) for p, v in d.items()} for c, d in data.items()}
    print("sweep seeds per point:", n)
    save(fig, out, "sel_prob_sweep")


# ---------------------------------------------------------------- timelines
def timeline(axes, run, color, ls, label, groups):
    """Plot one run on (thr, p95, inclusion) axes; groups = [(procs, style)]."""
    w, inc = load_windows(run), load_inclusion(run)
    if w:
        t = [r["t_start_s"] + 5 for r in w]
        axes[0].plot(t, [r["throughput_msg_s"] for r in w], color=color, ls=ls, lw=1.4, label=label)
        axes[1].plot(t, [r["p95_ms"] for r in w], color=color, ls=ls, lw=1.4)
    if inc:
        eps = sorted(inc)[:-1]   # last epoch is partial
        for procs, gls, gmark in groups:
            axes[2].plot(eps, [mean_of(inc, procs, [e]) for e in eps], color=color,
                         ls=gls, marker=gmark, ms=3, lw=1.2)


def style_timeline(axes, inc_label):
    axes[0].axhline(RATE, color="#8a8a8a", lw=1, ls=":", zorder=1)
    axes[0].set_ylabel("Throughput\n(msg/s)")
    axes[0].yaxis.set_major_formatter(THOUSANDS)
    axes[1].set_yscale("log")
    axes[1].yaxis.set_major_formatter(PLAIN)
    axes[1].set_ylabel("P95 latency\n(ms)")
    axes[2].set_ylabel(inc_label)
    axes[2].set_ylim(-0.03, 1.03)
    finish(axes[0]); finish(axes[1], "Time (s, 10 s windows)"); finish(axes[2], "Epoch")


def fig_timeline(root, out):
    fig, axes = plt.subplots(3, 1, figsize=(3.5, 4.6), constrained_layout=True)
    found = False
    for conf in CONF:
        run = os.path.join(root, f"sel_f3_{conf}", "optibrb_10000_13_3_selective-1.0_seed_0")
        if not os.path.isdir(run):
            continue
        found = True
        c = CONF[conf]
        timeline(axes, run, c["color"], c["ls"], c["label"],
                 [(VICTIMS, c["ls"], "o"), (ATTACKERS, ":", "x")])
        if conf == "dcx":   # epochs in which the expired disputes lapsed
            for e, (pairs, _) in load_disputes(run).items():
                if pairs == 0:
                    axes[2].axvspan(e - 0.5, e + 0.5, color=c["color"], alpha=0.12, lw=0)
    if not found:
        print("timeline: no data"); return
    style_timeline(axes, "Inclusion\n(victims o, attackers x)")
    fig.legend(*axes[0].get_legend_handles_labels(), loc="lower center",
               bbox_to_anchor=(0.5, 1.0), ncol=2, frameon=False)
    save(fig, out, "sel_timeline")


def fig_rotation(root, out):
    runs = [("rot50_off", "rotation every 50 s, no dispute control", "#eb6834", "--"),
            ("rot50_dcx", "rotation every 50 s, $K=5$", "#2a78d6", "-"),
            ("rot100_dcx", "rotation every 100 s, $K=5$", "#4a3aa7", "-.")]
    runs = [(os.path.join(root, t, "optibrb_10000_13_3_selective-1.0_seed_0"), *r)
            for t, *r in runs]
    runs = [r for r in runs if os.path.isdir(r[0])]
    if not runs:
        print("rotation: no data"); return
    sets = [[4, 5, 6], [7, 8, 9], [10, 11, 12]]
    have_w = any(load_windows(r[0]) for r in runs)
    nrows = len(runs) + 1 + (1 if have_w else 0)
    fig, axes = plt.subplots(nrows, 1, figsize=(3.5, 1.3 * nrows + 0.5), constrained_layout=True)
    for ax in axes[1:len(runs) + 1]:
        ax.sharex(axes[0])
    set_colors = ["#2a78d6", "#eb6834", "#2ca02c"]
    for ax, (run, label, color, ls) in zip(axes, runs):
        inc = load_inclusion(run)
        eps = sorted(inc)[:-1]
        for vs, sc in zip(sets, set_colors):
            ax.plot(eps, [mean_of(inc, vs, [e]) for e in eps], color=sc, lw=1.3,
                    label=f"victims {{{','.join(map(str, vs))}}}")
        ax.plot(eps, [mean_of(inc, ATTACKERS, [e]) for e in eps], color="k", ls=":", lw=1.3,
                label="attackers {1,2,3}")
        for e, (_, exc) in load_disputes(run).items():
            if exc:
                ax.axvspan(e - 0.5, e + 0.5, color="#bbbbbb", alpha=0.35, lw=0)
        ax.set_ylim(-0.03, 1.03)
        ax.set_ylabel("Inclusion")
        ax.set_title(label, loc="left")
        finish(ax)
    axes[0].legend(loc="lower left", ncol=2, frameon=False, fontsize=FONTSIZE - 2)
    if have_w:
        ax = axes[-1]
        for run, label, color, ls in runs:
            w = load_windows(run)
            if w:
                ax.plot([r["t_start_s"] + 5 for r in w], [r["p95_ms"] for r in w],
                        color=color, ls=ls, lw=1.3, label=label)
        ax.legend(loc="center right", frameon=False, fontsize=FONTSIZE - 2)
        ax.set_yscale("log"); ax.yaxis.set_major_formatter(PLAIN)
        ax.set_ylabel("P95 latency (ms)")
        finish(ax, "Time (s, 10 s windows)")
    ax = axes[len(runs)]
    for run, label, color, ls in runs:
        d = load_disputes(run)
        if d:
            eps = sorted(d)
            ax.plot(eps, [d[e][0] for e in eps], color=color, ls=ls, lw=1.4, label=label)
    ax.set_ylabel("Disputed pairs")
    ax.set_title("disputes (grey: attackers over the $f$ limit)", loc="left")
    ax.legend(loc="upper right", frameon=False, fontsize=FONTSIZE - 2)
    finish(ax, "Epoch")
    save(fig, out, "dispute_rotation")


def fig_async(root, out):
    runs = []
    for tag, pat, label, color, ls in [
            ("async_part_dcx", "*silent-to-none-at8_seed_*", "partitioned", "#2a78d6", "-"),
            ("async_delay_dcx", "*slow-2500-to-none-at8_seed_*", "2.5 s late", "#eb6834", "--"),
            ("async_dcx", "*slow-4000-to-none-at8_seed_*", "4 s late", "#4a3aa7", "-.")]:
        ok = [r for r in runs_of(root, tag, pat) if len(load_inclusion(r) or {}) >= 10]
        for i, run in enumerate(ok):
            seed = run.rsplit("_", 1)[1]
            runs.append((run, f"{label} (seed {seed})" , color, ls, 1.0 if i == 0 else 0.45))
    if not runs:
        print("async: no data"); return
    have_w = any(load_windows(r[0]) for r in runs)
    nrows = 3 if have_w else 2
    fig, axes = plt.subplots(nrows, 1, figsize=(3.5, 1.5 * nrows + 0.5), constrained_layout=True)
    for run, label, color, ls, alpha in runs:
        inc, d = load_inclusion(run), load_disputes(run)
        eps = sorted(inc)[:-1]
        axes[0].plot(eps, [mean_of(inc, ATTACKERS, [e]) for e in eps], color=color, ls=ls,
                     lw=1.3, alpha=alpha, label=label)
        de = sorted(d)
        axes[1].plot(de, [d[e][0] for e in de], color=color, ls=ls, lw=1.3, alpha=alpha)
        if have_w:
            w = load_windows(run)
            if w:
                axes[2].plot([r["t_start_s"] + 5 for r in w], [r["p95_ms"] for r in w],
                             color=color, ls=ls, lw=1.3, alpha=alpha)
    for ax in axes[:2]:
        ax.axvline(8, color="#9a9a9a", lw=1, ls="--")
    axes[0].set_ylabel("Inclusion of\nprocesses 1-3")
    axes[0].set_ylim(-0.03, 1.03)
    axes[0].legend(loc="lower right", frameon=False, fontsize=FONTSIZE - 2)
    axes[1].set_ylabel("Disputed pairs")
    finish(axes[0]); finish(axes[1], "Epoch (processes 1-3 timely from epoch 8)")
    if have_w:
        axes[2].set_yscale("log"); axes[2].yaxis.set_major_formatter(PLAIN)
        axes[2].set_ylabel("P95 latency (ms)")
        finish(axes[2], "Time (s, 10 s windows)")
    save(fig, out, "dispute_async")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("root")
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    fig_sweep(a.root, a.out)
    fig_timeline(a.root, a.out)
    fig_rotation(a.root, a.out)
    fig_async(a.root, a.out)


if __name__ == "__main__":
    main()
