#!/bin/bash
# Build binary variants for the overnight queue (2026-11-30).
cd "$(dirname "$0")/.."
module load cmake gcc 2>/dev/null
D=/var/scratch/jdecouch/optibrb_deps
common="-DCMAKE_BUILD_TYPE=Release -DSALTICIDAE_PREFIX=$D/salticidae -DLIBHOTSTUFF_DIR=$PWD/libhotstuff"
[ -d $D/libuv ] && common="$common -DLIBUV_PREFIX=$D/libuv"
build() {  # build <dir> <cxxflags>
  cmake $common -DCMAKE_CXX_FLAGS="$2" -B "$1" . > "$1.cmake.log" 2>&1 && cmake --build "$1" --parallel 12 > "$1.build.log" 2>&1 \
    && echo "BUILT $1" || echo "FAILED $1 (see $1.build.log)"
}
build build_v2 ""
for b in 8 64 256 1024 16384; do build build_pl$b "-DPAYLOAD_BYTES=$b"; done
echo BUILDS_DONE
