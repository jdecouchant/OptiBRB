#!/usr/bin/env python3
"""Replace <run>/committee/ (client pool input files, ~150 MB/run) by
<run>/committee_summary.csv.gz: for each pool file (kind, p), epoch, field and
process, how many of the epoch's pool committees contain the process.

Usage: compact_committees.py [--dry-run] [--min-age-min 60] <das5_runs dir>
Skips runs whose committee/ changed in the last --min-age-min minutes (running).
committee/ is removed only after the summary is written and re-read OK.
"""
import argparse, csv, gzip, os, re, shutil, sys, time

ap = argparse.ArgumentParser()
ap.add_argument("root")
ap.add_argument("--dry-run", action="store_true")
ap.add_argument("--min-age-min", type=float, default=60)
a = ap.parse_args()

FILE_RE = re.compile(r"^(send|echo|qecho|committees)_p_(\d+)\.txt$")


def run_n(run):
    m = re.match(r"^[a-z]+_\d+_(\d+)_\d+", os.path.basename(run))
    return int(m.group(1)) if m else 63


def newest_mtime(d):
    t = os.path.getmtime(d)
    for f in os.scandir(d):
        t = max(t, f.stat().st_mtime)
    return t


def summarize(cdir, n):
    files = sorted(f for f in os.listdir(cdir) if FILE_RE.match(f))
    epochs = None
    c0 = os.path.join(cdir, "committees_p_0.txt")
    if os.path.exists(c0):
        with open(c0) as fh:
            epochs = sum(1 for l in fh if l.strip())
    rows = []
    for f in files:
        kind, p = FILE_RE.match(f).groups()
        with open(os.path.join(cdir, f)) as fh:
            lines = [l.strip() for l in fh if l.strip()]
        if not lines:
            continue
        if kind == "committees" or not epochs:
            per = 1 if kind == "committees" else len(lines)
        else:
            per = len(lines) // epochs if len(lines) % epochs == 0 else len(lines)
        counts = {}  # (epoch, field) -> [count per process], total
        for i, l in enumerate(lines):
            e = i // per
            for k, bm in enumerate(x.strip() for x in l.split(",")):
                key = (e, k)
                if key not in counts:
                    counts[key] = [[0] * n, 0]
                c = counts[key]
                c[1] += 1
                for j, ch in enumerate(bm[:n]):
                    if ch == "1":
                        c[0][j] += 1
        for (e, k), (cnt, tot) in sorted(counts.items()):
            for j in range(n):
                rows.append((kind, int(p), e, k, j, cnt[j], tot))
    return files, rows


total_freed = 0
done = skipped = 0
now = time.time()
for dirpath, dirnames, _ in os.walk(a.root):
    if "committee" not in dirnames:
        continue
    dirnames.remove("committee")
    run, cdir = dirpath, os.path.join(dirpath, "committee")
    if now - newest_mtime(cdir) < a.min_age_min * 60:
        print(f"SKIP recent {run}", flush=True)
        skipped += 1
        continue
    size = sum(f.stat().st_size for f in os.scandir(cdir))
    files, rows = summarize(cdir, run_n(run))
    out = os.path.join(run, "committee_summary.csv.gz")
    if a.dry_run:
        print(f"DRY {run}: {len(files)} files, {size/1e6:.1f} MB -> {len(rows)} rows", flush=True)
        continue
    tmp = out + ".tmp"
    with gzip.open(tmp, "wt", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["kind", "p", "epoch", "field", "process", "count", "total"])
        w.writerows(rows)
    with gzip.open(tmp, "rt") as fh:
        nread = sum(1 for _ in fh) - 1
    if nread != len(rows):
        print(f"ERROR verify {run}: {nread} != {len(rows)}", flush=True)
        os.remove(tmp)
        continue
    os.replace(tmp, out)
    with open(os.path.join(run, "committee_REMOVED.txt"), "w") as fh:
        fh.write(f"committee/ ({len(files)} files, {size} bytes) removed {time.ctime()};"
                 f" per-epoch membership counts in committee_summary.csv.gz\n"
                 + "\n".join(files) + "\n")
    shutil.rmtree(cdir)
    total_freed += size
    done += 1
    print(f"OK {run}: freed {size/1e6:.1f} MB", flush=True)

print(f"DONE runs={done} skipped={skipped} freed={total_freed/1e9:.2f} GB", flush=True)
