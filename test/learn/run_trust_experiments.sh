#!/usr/bin/env bash
# Run all trust experiments under experiments/trust/, archive results under
# trust_results/, and regenerate trust score plots.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TRUST_EXPERIMENTS_DIR="$SCRIPT_DIR/experiments/trust"
TRUST_RESULTS_DIR="$SCRIPT_DIR/trust_results"
LEARNING_DIR="$(cd "$SCRIPT_DIR/../../learning" && pwd)"
VENV_ACTIVATE="$LEARNING_DIR/.env/bin/activate"

PLOT_IDS=(0 1 2 3 4 5 6 7 8 9 10 11 12)
PLOT_F=3

if [[ ! -f "$VENV_ACTIVATE" ]]; then
    echo "error: virtualenv not found at $VENV_ACTIVATE" >&2
    exit 1
fi

mkdir -p "$TRUST_RESULTS_DIR"

# shellcheck disable=SC1090
source "$VENV_ACTIVATE"

for exp_dir in "$TRUST_EXPERIMENTS_DIR"/*/; do
    [[ -d "$exp_dir" ]] || continue

    config="$exp_dir/config.json"
    if [[ ! -f "$config" ]]; then
        echo "Skipping $exp_dir (no config.json)"
        continue
    fi

    name="$(basename "$exp_dir")"
    dest="$TRUST_RESULTS_DIR/$name"

    echo "=== Running experiment: $name ==="
    (cd "$SCRIPT_DIR" && go run . -config="$config")

    echo "=== Archiving to: $dest ==="
    rm -rf "$dest"
    cp -R "$exp_dir" "$dest"

    data_dir="$dest/data"
    if [[ ! -f "$data_dir/trust_scores.csv" ]]; then
        echo "error: missing $data_dir/trust_scores.csv after run" >&2
        exit 1
    fi

    echo "=== Plotting trust scores for: $name ==="
    (
        cd "$LEARNING_DIR"
        python plot_trust_scores.py \
            --ids "${PLOT_IDS[@]}" \
            --f "$PLOT_F" \
            --dir "$data_dir"
    )

    echo "=== Done: $name ==="
    echo
done

echo "All trust experiments finished. Results in $TRUST_RESULTS_DIR"
