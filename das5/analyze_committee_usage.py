#!/usr/bin/env python3
"""
Aggregate [COMMITTEE_USAGE] lines from all client-*.log files in <run_dir>/logs/
and print per-process totals per epoch.

Usage:
    python3 analyze_committee_usage.py <run_dir> <n>

    <run_dir>  path to a das5_runs/<id>/ directory (or any dir containing logs/)
    <n>        number of OptiBRB processes
"""

import sys
import re
import glob
from collections import defaultdict

FIELDS = ["s_send_opt", "s_send_rec", "s_echo_opt", "s_echo_rec", "s_q_echo_opt", "s_q_echo_rec"]

def parse_line(line):
    """Return (epoch, {field: [int, ...]}) or None."""
    if "[COMMITTEE_USAGE]" not in line:
        return None
    m = re.search(r"epoch=(\d+)", line)
    if not m:
        return None
    epoch = int(m.group(1))
    values = {}
    for field in FIELDS:
        fm = re.search(rf"{field}=([\d,]+)", line)
        if fm:
            values[field] = list(map(int, fm.group(1).split(",")))
    return epoch, values

def main():
    if len(sys.argv) < 3:
        print(__doc__)
        sys.exit(1)

    run_dir = sys.argv[1].rstrip("/")
    n = int(sys.argv[2])

    log_pattern = f"{run_dir}/logs/client-*.log"
    log_files = sorted(glob.glob(log_pattern))
    if not log_files:
        print(f"No client logs found matching: {log_pattern}", file=sys.stderr)
        sys.exit(1)

    # aggregated[epoch][field][process] = sum across all client logs
    aggregated = defaultdict(lambda: {f: [0] * n for f in FIELDS})

    for log_file in log_files:
        with open(log_file) as fh:
            for line in fh:
                result = parse_line(line)
                if result is None:
                    continue
                epoch, values = result
                for field, vals in values.items():
                    if len(vals) != n:
                        print(f"WARNING: {log_file} epoch={epoch} {field} has {len(vals)} values, expected {n}", file=sys.stderr)
                        continue
                    for i, v in enumerate(vals):
                        aggregated[epoch][field][i] += v

    if not aggregated:
        print("No [COMMITTEE_USAGE] lines found.")
        return

    epochs = sorted(aggregated.keys())
    proc_ids = list(range(n))

    for epoch in epochs:
        print(f"\n=== epoch={epoch} ===")
        header = f"{'process':>8}" + "".join(f"  {f:>14}" for f in FIELDS) + f"  {'TOTAL':>10}"
        print(header)
        print("-" * len(header))
        data = aggregated[epoch]
        for p in proc_ids:
            vals = [data[f][p] for f in FIELDS]
            row = f"{p:>8}" + "".join(f"  {v:>14}" for v in vals) + f"  {sum(vals):>10}"
            print(row)
        print("-" * len(header))
        col_totals = [sum(data[f]) for f in FIELDS]
        row = f"{'TOTAL':>8}" + "".join(f"  {v:>14}" for v in col_totals) + f"  {sum(col_totals):>10}"
        print(row)

if __name__ == "__main__":
    main()
