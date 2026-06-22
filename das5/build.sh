#!/usr/bin/env bash
# Build the OptiBRB binary natively on DAS5.
#
# Run once from the login node (not inside a job):
#   bash das5/build.sh
#
# Output: build/main  (on shared NFS, readable from all compute nodes)
# Deps are installed into $DEPS_PREFIX (default: $HOME/optibrb_deps).

set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DEPS_PREFIX="${DEPS_PREFIX:-$HOME/optibrb_deps}"
BUILD_DIR="$ROOT/build"

echo "=== OptiBRB DAS5 build ==="
echo "Source root : $ROOT"
echo "Deps prefix : $DEPS_PREFIX"
echo "Binary out  : $BUILD_DIR/main"
echo ""

# ---------------------------------------------------------------------------
# 1. Load modules (run `module avail` on DAS5 to find exact names)
# ---------------------------------------------------------------------------
if command -v module &>/dev/null; then
    module load cmake   2>/dev/null || true
    module load gcc     2>/dev/null || true
    module load openssl 2>/dev/null || true
fi

# ---------------------------------------------------------------------------
# 2. libuv — build from source if not found system-wide
# ---------------------------------------------------------------------------
LIBUV_PREFIX=""
if pkg-config --exists libuv 2>/dev/null; then
    echo "[libuv] found via pkg-config, skipping source build"
else
    echo "[libuv] not found — building v1.48.0 from source..."
    LIBUV_SRC="$DEPS_PREFIX/src/libuv"
    LIBUV_PREFIX="$DEPS_PREFIX/libuv"

    if [ ! -d "$LIBUV_SRC/.git" ]; then
        git clone --depth=1 --branch v1.48.0 \
            https://github.com/libuv/libuv.git "$LIBUV_SRC"
    fi

    cmake -S "$LIBUV_SRC" -B "$LIBUV_SRC/_build" \
        -DCMAKE_BUILD_TYPE=Release \
        -DCMAKE_INSTALL_PREFIX="$LIBUV_PREFIX" \
        -DBUILD_TESTING=OFF \
        -DLIBUV_BUILD_SHARED=ON
    cmake --build "$LIBUV_SRC/_build" --parallel "$(nproc)"
    cmake --install "$LIBUV_SRC/_build"

    export PKG_CONFIG_PATH="$LIBUV_PREFIX/lib/pkgconfig:${PKG_CONFIG_PATH:-}"
    echo "[libuv] installed to $LIBUV_PREFIX"
fi

# ---------------------------------------------------------------------------
# 3. salticidae — build and install into $DEPS_PREFIX
# ---------------------------------------------------------------------------
SALTICIDAE_PREFIX="$DEPS_PREFIX/salticidae"
if [ -f "$SALTICIDAE_PREFIX/lib/libsalticidae.a" ] || \
   [ -f "$SALTICIDAE_PREFIX/lib/libsalticidae.so" ]; then
    echo "[salticidae] already built, skipping"
else
    echo "[salticidae] building..."
    cd "$ROOT/salticidae"
    # Must be an in-source build: cmake generates salticidae/config.h in the
    # source tree, and the sources include it without a prefix; out-of-source
    # builds put config.h in the build dir where the compiler can't find it.
    cmake \
        -DSALTICIDAE_NORMAL_LOG=OFF \
        -DSALTICIDAE_NOCHECKSUM=ON \
        -DCMAKE_BUILD_TYPE=Release \
        -DCMAKE_INSTALL_PREFIX="$SALTICIDAE_PREFIX" \
        .
    cmake --build . --parallel "$(nproc)"
    cmake --install .
    cd "$ROOT"
    echo "[salticidae] installed to $SALTICIDAE_PREFIX"
fi

# ---------------------------------------------------------------------------
# 4. libhotstuff (includes secp256k1 via autotools)
# ---------------------------------------------------------------------------
LIBHOTSTUFF_DIR="$ROOT/libhotstuff"
if [ -f "$LIBHOTSTUFF_DIR/libhotstuff.a" ]; then
    echo "[libhotstuff] already built, skipping"
else
    echo "[libhotstuff] building..."
    cd "$LIBHOTSTUFF_DIR"
    # secp256k1 uses autotools; must run autogen before cmake
    if [ ! -f secp256k1/configure ]; then
        cd secp256k1 && ./autogen.sh && cd ..
    fi
    # Must be in-source (cmake .): ExternalProject_Add resolves secp256k1
    # relative to the source tree; out-of-source builds point it at the
    # build dir where the submodule doesn't exist.
    cmake -DCMAKE_BUILD_TYPE=Release .
    cmake --build . --parallel "$(nproc)"
    # libhotstuff has no install target; CMakeLists.txt references it in-tree
    cd "$ROOT"
    echo "[libhotstuff] built in $LIBHOTSTUFF_DIR"
fi

# ---------------------------------------------------------------------------
# 5. Main binary
# ---------------------------------------------------------------------------
echo "[main] configuring..."
mkdir -p "$BUILD_DIR"

LIBUV_CMAKE_ARG=""
if [ -n "$LIBUV_PREFIX" ]; then
    LIBUV_CMAKE_ARG="-DLIBUV_PREFIX=$LIBUV_PREFIX"
fi

cmake \
    -DCMAKE_BUILD_TYPE=Release \
    -DSALTICIDAE_PREFIX="$SALTICIDAE_PREFIX" \
    -DLIBHOTSTUFF_DIR="$LIBHOTSTUFF_DIR" \
    ${LIBUV_CMAKE_ARG} \
    -B "$BUILD_DIR" \
    "$ROOT"

echo "[main] building..."
cmake --build "$BUILD_DIR" --parallel "$(nproc)"

echo ""
echo "=== Done: $BUILD_DIR/main ==="

# Print the LD_LIBRARY_PATH needed at runtime so launch.sh can use it.
RUNTIME_LIBS="$SALTICIDAE_PREFIX/lib:$LIBHOTSTUFF_DIR:$LIBHOTSTUFF_DIR/secp256k1/.libs"
if [ -n "$LIBUV_PREFIX" ]; then
    RUNTIME_LIBS="$LIBUV_PREFIX/lib:$RUNTIME_LIBS"
fi
echo ""
echo "Runtime LD_LIBRARY_PATH (copy this into das5/launch.sh if needed):"
echo "  $RUNTIME_LIBS"
