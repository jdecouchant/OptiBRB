import sys, os, re, csv, glob, json
# Attackers come from summary/meta.json (byz_nodes_configured); victims from the
# "Victims" header line launch.sh writes (runs since 2026-12-05), else from
# --victims a,b,c (or a-b), else 4,5,6 (the n=13 setup).
def parse_ids(s):
    out = set()
    for part in s.replace(";", ",").split(","):
        part = part.strip()
        if not part: continue
        if "-" in part: a, b = part.split("-"); out |= set(range(int(a), int(b) + 1))
        else: out.add(int(part))
    return out
args = sys.argv[1:]
cli_vic = None
if "--victims" in args:
    i = args.index("--victims"); cli_vic = parse_ids(args[i + 1]); del args[i:i + 2]
def ids_for(run):
    att, vic, n = {1, 2, 3}, None, 13
    mj = run + "/summary/meta.json"
    if os.path.exists(mj):
        meta = json.load(open(mj))
        att = set(meta.get("byz_nodes_configured") or att); n = int(meta.get("n", n))
        for l in meta.get("out_header", []):
            m = re.match(r"Victims\s*:\s*(.*)", l)
            if m and m.group(1).strip() not in ("", "-", "none"):
                vic = parse_ids(m.group(1).strip().split()[0])
    if vic is None:
        for out in glob.glob(run + "/*_optibrb.out"):
            for l in open(out, errors="replace"):
                m = re.match(r"Victims\s*:\s*(\S+)", l)
                if m and m.group(1) not in ("-", "none"): vic = parse_ids(m.group(1))
    if vic is None: vic = cli_vic if cli_vic is not None else {4, 5, 6}
    return sorted(att), sorted(vic)
for run in args:
    ATT, VIC = ids_for(run)
    print("=" * 100); print(run); print(f"attackers {ATT}  victims {VIC}")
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
    show_a, show_v = ATT[:5], VIC[:5]   # per-node columns: first 5 of each
    print(f"{'ep':>3} {'thr':>7} {'p50ms':>8} {'p95ms':>8} | {'att%':>5} {'vic%':>5}  per-node opt share (att {show_a} | vic {show_v})")
    for ep in sorted(set(usage) | set(win)):
        w = win.get(ep, {}); u = usage.get(ep, {})
        tot = sum(u.values()) or 1
        a = 100 * sum(u.get(i, 0) for i in ATT) / tot; v = 100 * sum(u.get(i, 0) for i in VIC) / tot
        per = " ".join(f"{100*u.get(i,0)/tot:4.1f}" for i in show_a) + " | " + " ".join(f"{100*u.get(i,0)/tot:4.1f}" for i in show_v)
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
        g = [l.strip() for l in open(cl) if "GRACE epoch" in l]
        if g: print(f"controller grace used in {len(g)} epochs; last: {g[-1][:160]}")
