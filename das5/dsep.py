import re, collections, sys
A, V = {1,2,3}, {4,5,6}
cls = collections.defaultdict(list)
for l in open(sys.argv[1]):
    m = re.search(r"epoch=(\d+) observer=(\d+) target=(\d+) missing=(\d+) expected=(\d+)", l)
    if not m: continue
    e, o, t, mi, ex = map(int, m.groups())
    if o in V and t in A: k = "victim->attacker"
    elif t in V: k = "any->victim"
    elif o in A or t in A: k = "attacker-involved(other)"
    else: k = "honest->honest"
    cls[(k, "early" if e < 6 else "late")].append(mi / ex)
for k in sorted(cls):
    v = sorted(cls[k]); n = len(v)
    print(f"{k[0]:>26} {k[1]:>5} n={n:4d} min={v[0]:.3f} p50={v[n//2]:.3f} p95={v[int(n*.95)]:.3f} max={v[-1]:.3f}")
