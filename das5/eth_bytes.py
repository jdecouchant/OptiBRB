import csv, glob, re, sys
for t in sys.argv[1:]:
    for d in sorted(glob.glob(t + "/*/")):
        b = open(d + "analysis/bytes.txt").read()
        med = int(re.search(r"median=([\d,]+)", b).group(1).replace(",", ""))
        old = re.search(r"all-node RX / median deliveries\): ([\d,.]+)", b).group(1)
        tot = {}
        files = glob.glob(d + "net/*_net.csv")
        for f in files:
            first, last = {}, {}
            for r in csv.DictReader(open(f)):
                i = r["iface"]; v = int(r["rx_bytes"])
                first.setdefault(i, v); last[i] = v
            for i in first:
                tot[i] = tot.get(i, 0) + last[i] - first[i]
        print("%-45s eth0=%9.1f ib0=%9.1f old_all=%s nodes=%d" % (
            d, tot.get("eth0", 0) / med, tot.get("ib0", 0) / med, old, len(files)))
