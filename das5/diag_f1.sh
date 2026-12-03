#!/usr/bin/env bash
# 2026-12-02: where does OptiBRB's f=1 throughput cost come from?
# Part 1, throughput at 45k msg/s offered, n=13, f=1, seed 0 (binary build_diag,
# branch perf-diag), tags diag_f1_<variant>:
#   opt_base, opt_fixed (OPTIBRB_FIXED_COMMITTEE=1), opt_nolat
#   (OPTIBRB_NO_BID_LATENCY_LOG=1), opt_fixed_nolat, bbrb_base, bbrb_nolat.
# Part 2, syscalls per delivered broadcast on replica node-2 (perf stat on the
# syscall tracepoints, strace -c as fallback) plus per-thread CPU, for
# opt_base, opt_fixed, bbrb_base -> diag_f1/<variant>_{syscalls,top}.txt
# Then restarts the consolidation scheduler (das5/consolidate2.sh), which
# resumes where it stopped.
cd "$(dirname "$0")/.."
export DEPS_PREFIX=/var/scratch/jdecouch/optibrb_deps
export OPTIBRB_BINARY=$PWD/build_diag/main OPTIBRB_COMPACT_COMMITTEES=1
block() { echo "===== BLOCK $* ($(date "+%F %T"))"; }

block "part 1: throughput at 45k"
tp() { local tag=$1 proto=$2; shift 2
  env "$@" MAX_TRIES=2 N=13 F=1 NET=eth RPH=1 CPH=1 RATES=45000 SEEDS=0 PROTOCOLS=$proto \
    TIME=00:03:00 ANALYSIS_MARGIN_MIN=12 TAG=diag_f1_$tag bash das5/sweep_scale.sh; }
tp opt_base        optibrb
tp opt_fixed       optibrb OPTIBRB_FIXED_COMMITTEE=1
tp opt_nolat       optibrb OPTIBRB_NO_BID_LATENCY_LOG=1
tp opt_fixed_nolat optibrb OPTIBRB_FIXED_COMMITTEE=1 OPTIBRB_NO_BID_LATENCY_LOG=1
tp bbrb_base       bonomi
tp bbrb_nolat      bonomi  OPTIBRB_NO_BID_LATENCY_LOG=1

block "part 2: syscalls per broadcast"
OUT=$PWD/diag_f1; mkdir -p $OUT
REP=$(printf 1.0%.0s, $(seq 1 13)); REP=${REP%,}
BL=$(paste -sd, das5/blacklist_hosts.txt)
prof() { local name=$1 proto=$2; shift 2
  local extra=(); [[ $proto == optibrb ]] && extra=(--initial-reputation $REP --bootstrapping-threshold 0 --recovery-timeout-ms 500000)
  local out J R H
  out=$(env "$@" OPTIBRB_RUN_S=180 bash das5/submit.sh --n 13 --f 1 --byz-nodes 1 --byz-type none \
        --protocol $proto --delay-ms 0 --time 00:08:00 --desired-rate 45000 --seed 0 \
        --replicas-per-host 1 --clients-per-host 1 --net eth --exclude-hosts "$BL" "${extra[@]}")
  J=$(grep -o "[0-9]*$" <<<"$out" | tail -1); echo "$name job=$J"
  R=$PWD/das5_runs/$J/logs
  until [ -s $R/node-2.host ]; do sleep 5; done
  H=$(cat $R/node-2.host); echo "$name host=$H"
  sleep 70
  srun --overlap --jobid=$J -w $H -N1 -n1 bash -c "
    P=\$(pgrep -f \"^[^ ]*/main node-2 \" | head -1); echo pid=\$P
    L=$R/node-2.log
    top -b -H -n1 -d 2 -p \$P | sed -n 7,14p > $OUT/${name}_top.txt
    d0=\$(grep -c \"was delivered\" \$L)
    perf stat -e \"syscalls:sys_enter_*\" -p \$P -- sleep 20 > $OUT/${name}_perfstat_raw.txt 2>&1
    d1=\$(grep -c \"was delivered\" \$L)
    echo \"deliveries_in_window=\$((d1 - d0)) window_s=20\" > $OUT/${name}_syscalls.txt
    grep -E \"^ +[0-9,]+ +syscalls:\" $OUT/${name}_perfstat_raw.txt | sed \"s/,//g\" | awk \"\\\$1 > 0\" | sort -rn >> $OUT/${name}_syscalls.txt
    if ! grep -q syscalls: $OUT/${name}_syscalls.txt && command -v strace >/dev/null; then
      echo \"perf tracepoints unavailable, strace -c fallback (slows the process)\" >> $OUT/${name}_syscalls.txt
      d0=\$(grep -c \"was delivered\" \$L)
      timeout -s INT 10 strace -c -f -p \$P -o $OUT/${name}_strace.txt
      d1=\$(grep -c \"was delivered\" \$L)
      echo \"strace deliveries_in_window=\$((d1 - d0)) window_s=10\" >> $OUT/${name}_syscalls.txt
    fi"
  scancel $J; while squeue -h -j $J 2>/dev/null | grep -q .; do sleep 5; done
}
prof opt_base  optibrb
prof opt_fixed optibrb OPTIBRB_FIXED_COMMITTEE=1
prof bbrb_base bonomi
echo DIAG_F1_DONE

block "restart consolidation"
setsid nohup bash das5/consolidate2.sh >> consolidate2.log 2>&1 < /dev/null &
echo "consolidate2 restarted"
