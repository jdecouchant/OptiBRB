#!/usr/bin/env bash
# Attack blocks of master.sh, rerun after the compact-mode RECOVER fix
# (2026-11-30 ~22:45): RECOVER payloads carry no committee; resolving their
# empty reference blocked the event loop 2 s per message. Fixed in build_v2.
# Original header:: recompute every figure/table of
# the paper with the compact (4-byte) committee encoding, then the extra
# experiments for the reviewer response. Runs alongside fig2_compact.sh
# (OptiBRB Fig. 2/3) and table2_both.sh (Table II).
#
# Every block is independent: a failed block is logged and the queue moves on.
# Jobs whose SLURM limit exceeds 15 min only start between 20:00 and 07:00
# (DAS5 daytime rule). Progress: grep -E "BLOCK|done:|UNHEALTHY|ERROR" master.log
cd "$(dirname "$0")/.."
V2=$PWD/build_v2/main          # compact refs + timer fix + pdelay/pomit + runtime reporting attack
C4=$PWD/build_compact/main     # binary of the running Fig. 2/3 OptiBRB sweep
export OPTIBRB_COMPACT_COMMITTEES=1

night_only() {  # wait until 20:00-07:00
    while h=$((10#$(date +%H))); (( h >= 7 && h < 20 )); do sleep 300; done
}
block() { echo "===== BLOCK $* ($(date '+%F %T'))"; }

# ---- P1: paper attack figures (f=3, n=13, 10k msg/s) -------------------------
block "P1 attacks f=3 (Fig. 5, adaptive, reporting, Fig. 6)"
night_only
p1() {  # p1 <tag> <extra env...>
    local tag=$1; shift
    env "$@" OPTIBRB_BINARY=$V2 MAX_TRIES=2 N=13 F=3 NET=eth RPH=1 CPH=1 RATES="10000" \
        SEEDS="0" TAG=$tag bash das5/sweep_scale.sh
}
for t in silent equivocate slow:300; do                       # Fig. 5 (static)
    p1 paper_static_f3 BYZ_TYPE=$t EPOCHS=30 RECOVERY_MS=1000 BOOT=5 TIME=00:12:00 PROTOCOLS=optibrb
done
for t in silent equivocate slow:300; do                       # adaptive (text)
    p1 paper_adaptive_f3 BYZ_TYPE=none SWITCH_EPOCH=10 SWITCHED_TYPE=$t EPOCHS=40 \
        RECOVERY_MS=1000 BOOT=5 TIME=00:15:00 PROTOCOLS=optibrb
done
p1 paper_reporting_f3 BYZ_TYPE=none REPORTING=1 EPOCHS=30 RECOVERY_MS=1000 BOOT=5 \
    TIME=00:12:00 PROTOCOLS=optibrb                            # reporting (text)
p1 paper_timeline_f3 BYZ_TYPE=silent EPOCHS=30 RECOVERY_MS=100 BOOT=5 SAVE_SUMMARY=1 \
    TIME=00:12:00 PROTOCOLS=optibrb                            # Fig. 6
p1 paper_timeline_f3 BYZ_TYPE=silent EPOCHS=30 RECOVERY_MS=100 BOOT=5 SAVE_SUMMARY=1 \
    TIME=00:06:00 PROTOCOLS="bracha bonomi"

# ---- A4: f=4 attacks (Reviewer B), night only ---------------------------------
block "A4 attacks f=4"
a4() {  # a4 <type> <recovery_ms>
  local t=$1 bt=$1 rep=0
  [[ $t == reporting ]] && { bt=none; rep=1; }
  night_only
  OPTIBRB_BINARY=$V2 MAX_TRIES=2 BYZ_TYPE=$bt REPORTING=$rep EPOCHS=30 RECOVERY_MS=$2 BOOT=5 \
    N=13 F=4 NET=eth RPH=1 CPH=1 RATES="10000" PROTOCOLS="optibrb" SEEDS="0" \
    TAG=attacks_n13_f4_rt$2 TIME=00:20:00 bash das5/sweep_scale.sh
}
for t in silent slow:300 equivocate reporting pdelay:0.05:300 pdelay:0.2:300 pdelay:0.5:300 pomit:0.05 pomit:0.2; do
  a4 "$t" 100
done
for t in pdelay:0.05:300 pdelay:0.2:300 pdelay:0.5:300; do
  a4 "$t" 1000
done

block "ATTACKS DONE"
echo FIXATTACKS_DONE
