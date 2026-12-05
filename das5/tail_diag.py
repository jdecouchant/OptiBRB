#!/usr/bin/env python3
"""Where does the n=31 latency tail come from?

tail_diag.py <run_dir> [--slow-ms 100]

Per (replica, bid) latency = replica "was delivered" time - client
"[BROADCAST] bid=" time (same definition as analyze_results.py).
Prints: overall percentiles; slow pairs (> slow-ms) by second of send time,
with the epoch-switch times of the clients; slow pairs by replica and by
client; and, for the slow broadcasts, how many replicas were slow (all ->
the broadcast itself stalled; one -> that replica stalled).
"""
import collections, glob, gzip, os, re, sys

args = sys.argv[1:]
slow_ms = 100.0
if "--slow-ms" in args:
    i = args.index("--slow-ms"); slow_ms = float(args[i + 1]); del args[i:i + 2]
run = args[0]
logs = os.path.join(run, "logs")

TS = re.compile(r"^(\d\d):(\d\d):(\d\d\.\d+)")
def ts(line):
    m = TS.match(line)
    return None if not m else int(m.group(1)) * 3600 + int(m.group(2)) * 60 + float(m.group(3))

def opener(p):
    return gzip.open(p, "rt", errors="replace") if p.endswith(".gz") else open(p, errors="replace")

send, epoch_switch = {}, collections.defaultdict(list)
for p in sorted(glob.glob(os.path.join(logs, "client-*.log*"))):
    name = os.path.basename(p).split(".")[0]
    with opener(p) as fh:
        for line in fh:
            if "[BROADCAST] bid=" in line:
                send[line.rsplit("bid=", 1)[1].strip()] = ts(line)
            elif "[EPOCH] Loaded committee pool for epoch" in line:
                epoch_switch[int(line.rsplit(" ", 1)[1])].append((ts(line), name))

lat = collections.defaultdict(dict)       # bid -> replica -> ms
pool_miss = {}
DEL = re.compile(r"bid=([^>]+)> was delivered")
for p in sorted(glob.glob(os.path.join(logs, "node-*.log*"))):
    if "_net" in p or "_top" in p or "_obs" in p: continue
    node = os.path.basename(p).split(".")[0]
    with opener(p) as fh:
        for line in fh:
            if "was delivered" in line:
                m = DEL.search(line)
                if m and m.group(1) in send:
                    lat[m.group(1)][node] = (ts(line) - send[m.group(1)]) * 1000
            elif "[POOL_MISS]" in line:
                pool_miss[node] = line.rsplit("misses=", 1)[1].strip()

vals = sorted(v for d in lat.values() for v in d.values())
def pc(q): return vals[min(len(vals) - 1, int(q / 100 * len(vals)))]
t0 = min(send.values())
print(f"run {run}")
print(f"pairs {len(vals)}  bids {len(lat)} / sent {len(send)}  p50 {pc(50):.2f}  p95 {pc(95):.2f}  p99 {pc(99):.2f}  p99.9 {pc(99.9):.1f}  max {vals[-1]:.1f} ms")
print(f"pool misses (last value per replica): {collections.Counter(pool_miss.values())}")
never = len(send) - len(lat)
print(f"broadcasts never delivered anywhere: {never}")

slow = [(b, n, v) for b, d in lat.items() for n, v in d.items() if v > slow_ms]
print(f"\nslow pairs (> {slow_ms:.0f} ms): {len(slow)} = {100 * len(slow) / max(1, len(vals)):.2f}% of pairs")
if not slow: sys.exit()

print("\nby second of send time (only seconds with slow pairs):")
per_s = collections.Counter(int(send[b] - t0) for b, _, _ in slow)
sw = sorted((min(t for t, _ in v) - t0, max(t for t, _ in v) - t0, e) for e, v in epoch_switch.items())
print("  epoch switches (first..last client, s since start): " +
      ", ".join(f"e{e}@{a:.1f}..{b:.1f}" for a, b, e in sw))
for s in sorted(per_s):
    near = [e for a, b, e in sw if a - 1 <= s <= b + 3]
    print(f"  t={s:4d}s  slow pairs {per_s[s]:7d}  {'near switch e' + str(near) if near else ''}")

print("\nslow pairs by replica:")
for n, c in collections.Counter(n for _, n, _ in slow).most_common(10): print(f"  {n:8s} {c}")
print("slow pairs by client:")
for c, k in collections.Counter(b.split(':')[0] for b, _, _ in slow).most_common(10): print(f"  {c:10s} {k}")

slow_bids = collections.Counter(b for b, _, _ in slow)
hist = collections.Counter(min(k, 31) for k in slow_bids.values())
print(f"\nslow broadcasts: {len(slow_bids)}; #replicas slow per broadcast: " +
      ", ".join(f"{k}:{hist[k]}" for k in sorted(hist)))
lv = sorted(v for _, _, v in slow)
print(f"slow-pair latency: min {lv[0]:.0f}  median {lv[len(lv)//2]:.0f}  max {lv[-1]:.0f} ms")
