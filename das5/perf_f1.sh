#!/bin/bash
# Profile one honest replica (node-2) at n=13, f=1, 35k msg/s: OptiBRB vs B-BRB.
# Same settings as fig2_compact.sh (compact refs, recovery 500 s, rep 1.0).
# Output: perf_f1/<proto>_{top,flat,children}.txt
cd "$(dirname "$0")/.."
export DEPS_PREFIX=/var/scratch/jdecouch/optibrb_deps
export OPTIBRB_BINARY=$PWD/build_mm4/main OPTIBRB_COMPACT_COMMITTEES=1 OPTIBRB_RUN_S=180
until grep -q FIX_PAYLOAD_DONE fix_payload.log; do sleep 30; done
OUT=$PWD/perf_f1; mkdir -p $OUT
REP=$(printf 1.0%.0s, $(seq 1 13)); REP=${REP%,}
BL=$(paste -sd, das5/blacklist_hosts.txt)
for proto in optibrb bonomi; do
  extra=(); [[ $proto == optibrb ]] && extra=(--initial-reputation $REP --bootstrapping-threshold 0 --recovery-timeout-ms 500000)
  out=$(bash das5/submit.sh --n 13 --f 1 --byz-nodes 1 --byz-type none --protocol $proto --delay-ms 0 \
        --time 00:08:00 --desired-rate 35000 --seed 0 --replicas-per-host 1 --clients-per-host 1 \
        --net eth --exclude-hosts "$BL" "${extra[@]}")
  J=$(grep -o "[0-9]*$" <<<"$out" | tail -1); echo "$proto job=$J"
  R=das5_runs/$J/logs
  until [ -s $R/node-2.host ]; do sleep 5; done
  H=$(cat $R/node-2.host); echo "$proto host=$H"
  sleep 70
  srun --overlap --jobid=$J -w $H -N1 -n1 bash -c "
    P=\$(pgrep -f \"^[^ ]*/main node-2 \" | head -1); echo pid=\$P; ps -o pid,args -p \$P | cut -c1-80
    top -b -H -n1 -d 2 -p \$P | sed -n 7,14p > $OUT/${proto}_top.txt
    perf record -F 999 --call-graph dwarf,16384 -p \$P -o /local/\$USER/perf_${proto}.data -- sleep 20 > /dev/null 2>&1
    perf report -i /local/\$USER/perf_${proto}.data --stdio --no-children --sort comm,dso,symbol --percent-limit 0.5 2>/dev/null | grep -E \"^ +[0-9]\" | head -60 > $OUT/${proto}_flat.txt
    perf report -i /local/\$USER/perf_${proto}.data --stdio --children --sort symbol --percent-limit 2 -g none 2>/dev/null | grep -E \"^ +[0-9]\" | head -60 > $OUT/${proto}_children.txt
    rm -f /local/\$USER/perf_${proto}.data"
  scancel $J; while squeue -h -j $J 2>/dev/null | grep -q .; do sleep 5; done
done
echo PERF_F1_DONE
