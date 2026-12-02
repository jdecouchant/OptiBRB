p = "das5/net_sample.sh"
c = open(p).read()
old = '"$@"\nRC=$?\n'
new = '''# Run CMD as a child and forward SIGUSR1 (the controller's adaptive byz
# switch, sent to the srun task = this wrapper) to it. Without the trap bash
# dies on SIGUSR1, the srun step ends and the replica is killed (2026-12-02).
"$@" &
CHILD=$!
trap 'kill -USR1 "$CHILD" 2>/dev/null' USR1
while true; do
    wait "$CHILD"; RC=$?
    kill -0 "$CHILD" 2>/dev/null || break
done
'''
assert c.count(old) == 1, "pattern not found"
open(p + ".new", "w").write(c.replace(old, new))
