import glob, gzip, os, re, sys
# gaps.py <run_dir> <from_hh:mm:ss> <to_hh:mm:ss>: per replica, largest gap between
# consecutive log lines and between deliveries in the window, plus non-delivery lines.
run, a, b = sys.argv[1:4]
def sec(s): h, m, x = s.split(":"); return int(h) * 3600 + int(m) * 60 + float(x)
A, B = sec(a), sec(b)
TS = re.compile(r"^(\d\d:\d\d:\d\d\.\d+)")
for p in sorted(glob.glob(os.path.join(run, "logs", "node-*.log.gz")), key=lambda p: int(re.search(r"node-(\d+)", p).group(1))):
    node = os.path.basename(p).split(".")[0]
    last_any = last_del = None; gmax_any = gmax_del = (0, None); other = []
    with gzip.open(p, "rt", errors="replace") as fh:
        for line in fh:
            m = TS.match(line)
            if not m: continue
            t = sec(m.group(1))
            if t < A: continue
            if t > B: break
            if last_any is not None and t - last_any > gmax_any[0]: gmax_any = (t - last_any, m.group(1))
            last_any = t
            if "was delivered" in line:
                if last_del is not None and t - last_del > gmax_del[0]: gmax_del = (t - last_del, m.group(1))
                last_del = t
            elif len(other) < 4:
                other.append(line.strip()[:150])
    print(f"{node:8s} max gap any {gmax_any[0]*1000:7.0f} ms (ends {gmax_any[1]})  deliveries {gmax_del[0]*1000:7.0f} ms (ends {gmax_del[1]})")
    for o in other: print("     ", o)
