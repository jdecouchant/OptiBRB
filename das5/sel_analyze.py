import sys, os, re, csv, glob
ATT, VIC = {1, 2, 3}, {4, 5, 6}
for run in sys.argv[1:]:
    print("=" * 100); print(run)
    out = glob.glob(run + "/analysis/slurm_local.out")
    if out:
        t = open(out[0]).read()
        m = re.search(r"THROUGHPUT:\s+([\d.]+)", t); p50 = re.search(r"p50\s*:\s*([\d.]+)", t); p95 = re.search(r"p95\s*:\s*([\d.]+)", t)
        print(f"overall: thr={m and m.group(1)} p50={p50 and p50.group(1)} p95={p95 and p95.group(1)}")
    # committee share per epoch (optimistic committees)
    usage = {}
    cu = run + "/analysis/committee_usage.txt"
    if os.path.exists(cu):
        ep = None
        for line in open(cu):
            m = re.match(r"=== epoch=(\d+) ===", line)
            if m: ep = int(m.group(1)); usage[ep] = {}; continue
            parts = line.split()
            if ep is not None and len(parts) == 8 and parts[0].isdigit():
                usage[ep][int(parts[0])] = int(parts[1]) + int(parts[3]) + int(parts[5])
    win = {}
    wf = run + "/summary/windows_10s.csv"
    if os.path.exists(wf):
        for r in csv.DictReader(open(wf)): win[int(r["epoch"])] = r
    print(f"{'ep':>3} {'thr':>7} {'p50ms':>8} {'p95ms':>8} | {'att%':>5} {'vic%':>5}  per-node opt share (att 1-3 | vic 4-6)")
    for ep in sorted(set(usage) | set(win)):
        w = win.get(ep, {}); u = usage.get(ep, {})
        tot = sum(u.values()) or 1
        a = 100 * sum(u.get(i, 0) for i in ATT) / tot; v = 100 * sum(u.get(i, 0) for i in VIC) / tot
        per = " ".join(f"{100*u.get(i,0)/tot:4.1f}" for i in (1, 2, 3)) + " | " + " ".join(f"{100*u.get(i,0)/tot:4.1f}" for i in (4, 5, 6))
        print(f"{ep:>3} {w.get('throughput_msg_s','-'):>7} {w.get('p50_ms','-'):>8} {w.get('p95_ms','-'):>8} | {a:5.1f} {v:5.1f}  {per}")
    dl = glob.glob(run + "/learning/disputes.log")
    if dl:
        new = [l.strip() for l in open(dl[0]) if l.strip().endswith("NEW")]
        print(f"disputes (NEW pairs): {len(new)}")
        for l in new[:30]: print("  ", l)
    cl = run + "/controller.log"
    if os.path.exists(cl):
        d = [l.strip() for l in open(cl) if "[dispute]" in l]
        for l in d[:3] + (["..."] if len(d) > 6 else []) + d[-3:]: print("  ", l[:200])
