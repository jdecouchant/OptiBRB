#!/usr/bin/env python3
"""Bytes-on-the-network per delivered broadcast, from *_net.csv samples.

Usage: python3 das5/analyze_bytes.py das5_runs/<id> [--csv]

Reads the per-node /proc/net/dev samples written by das5/net_sample.sh and
the replica logs, and reports total network bytes per BRB-delivered broadcast.

Method:
- Per node, per interface: delta = last sample - first sample (cumulative
  kernel counters). The node's traffic is taken from the interface with the
  largest RX delta (excluding loopback) — protocol traffic dwarfs everything
  else on it.
- RX is the headline metric: replicas and clients write their logs to NFS,
  which inflates TX with non-protocol bytes, while the RX cost of those
  writes is only TCP acks. Summed across all replica + client nodes, RX
  counts every protocol message exactly once at its receiver.
- Deliveries: median per-replica count of "was delivered" log lines. Each
  replica delivers each broadcast once, so this is the number of broadcasts
  the median replica completed during the measured window.
"""

import csv
import glob
import os
import re
import statistics
import sys


def resolve_logs_dir(path):
    if os.path.isdir(os.path.join(path, "logs")):
        return os.path.join(path, "logs")
    return path


def parse_net_csv(path):
    """Return {iface: (rx_delta, tx_delta, n_samples, duration_s)}."""
    first, last = {}, {}
    t_first, t_last = {}, {}
    counts = {}
    with open(path) as fh:
        reader = csv.reader(fh)
        header = next(reader, None)
        for row in reader:
            if len(row) != 4:
                continue
            try:
                ts, iface, rx, tx = float(row[0]), row[1], int(row[2]), int(row[3])
            except ValueError:
                continue
            if iface not in first:
                first[iface] = (rx, tx)
                t_first[iface] = ts
            last[iface] = (rx, tx)
            t_last[iface] = ts
            counts[iface] = counts.get(iface, 0) + 1
    out = {}
    for iface in first:
        rx0, tx0 = first[iface]
        rx1, tx1 = last[iface]
        out[iface] = (rx1 - rx0, tx1 - tx0, counts[iface], t_last[iface] - t_first[iface])
    return out


def main():
    if len(sys.argv) < 2:
        print(__doc__)
        return 1
    run_dir = sys.argv[1]
    emit_csv = "--csv" in sys.argv[2:]
    logs_dir = resolve_logs_dir(run_dir)

    rows = []           # (role, node, iface, rx, tx, samples, duration)
    totals = {"replica": [0, 0], "client": [0, 0]}
    for path in sorted(glob.glob(os.path.join(logs_dir, "*_net.csv"))):
        base = os.path.basename(path)
        m = re.match(r"(node|client)-(\d+)_net\.csv$", base)
        if not m:
            continue
        role = "replica" if m.group(1) == "node" else "client"
        name = f"{m.group(1)}-{m.group(2)}"
        per_iface = parse_net_csv(path)
        candidates = {i: v for i, v in per_iface.items() if i != "lo"}
        if not candidates:
            print(f"WARNING: {base}: no non-loopback interface data", file=sys.stderr)
            continue
        iface, (rx, tx, n, dur) = max(candidates.items(), key=lambda kv: kv[1][0])
        rows.append((role, name, iface, rx, tx, n, dur))
        totals[role][0] += rx
        totals[role][1] += tx

    if not rows:
        print(f"ERROR: no *_net.csv files under {logs_dir}", file=sys.stderr)
        return 1

    # Deliveries per replica.
    deliveries = {}
    for path in sorted(glob.glob(os.path.join(logs_dir, "node-*.log"))):
        m = re.search(r"node-(\d+)\.log$", path)
        if not m:
            continue
        cnt = 0
        with open(path, errors="replace") as fh:
            for line in fh:
                if "was delivered" in line:
                    cnt += 1
        deliveries[int(m.group(1))] = cnt

    med_deliv = statistics.median(deliveries.values()) if deliveries else 0

    print(f"== bytes analysis: {run_dir} ==")
    print(f"{'role':8} {'node':10} {'iface':8} {'rx_bytes':>15} {'tx_bytes':>15} {'samples':>8} {'dur_s':>7}")
    for role, name, iface, rx, tx, n, dur in rows:
        print(f"{role:8} {name:10} {iface:8} {rx:>15,} {tx:>15,} {n:>8} {dur:>7.0f}")

    rep_rx, rep_tx = totals["replica"]
    cli_rx, cli_tx = totals["client"]
    all_rx = rep_rx + cli_rx
    all_tx = rep_tx + cli_tx
    print()
    print(f"totals: replicas rx={rep_rx:,} tx={rep_tx:,} | clients rx={cli_rx:,} tx={cli_tx:,}")
    if deliveries:
        print(f"deliveries per replica: median={med_deliv:,.0f} "
              f"min={min(deliveries.values()):,} max={max(deliveries.values()):,}")
    if med_deliv > 0:
        print()
        print(f"bytes per delivered broadcast (all-node RX / median deliveries): {all_rx / med_deliv:,.1f}")
        print(f"  replicas-only RX / deliveries: {rep_rx / med_deliv:,.1f}")
        print(f"  (TX equivalents, NFS-log-inflated: all={all_tx / med_deliv:,.1f}, "
              f"replicas={rep_tx / med_deliv:,.1f})")

    if emit_csv:
        out_dir = os.path.join(run_dir, "analysis")
        os.makedirs(out_dir, exist_ok=True)
        out_path = os.path.join(out_dir, "bytes_per_node.csv")
        with open(out_path, "w", newline="") as fh:
            w = csv.writer(fh)
            w.writerow(["role", "node", "iface", "rx_bytes", "tx_bytes", "samples", "duration_s"])
            for r in rows:
                w.writerow(r)
            w.writerow([])
            w.writerow(["median_deliveries", f"{med_deliv:.0f}"])
            w.writerow(["bytes_per_delivery_rx", f"{all_rx / med_deliv:.1f}" if med_deliv else "nan"])
        print(f"\nwrote {out_path}")

    return 0


if __name__ == "__main__":
    sys.exit(main())
