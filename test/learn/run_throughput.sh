#!/usr/bin/env bash
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
EXPERIMENTS_DIR="$SCRIPT_DIR/experiments"

for dir in "$EXPERIMENTS_DIR"/throughput_*/; do
    config="$dir/config.json"
    if [[ ! -f "$config" ]]; then
        echo "Skipping $dir (no config.json)"
        continue
    fi
    echo "=== Running: $dir ==="
    (cd "$SCRIPT_DIR" && go run . -config="$config")
done
