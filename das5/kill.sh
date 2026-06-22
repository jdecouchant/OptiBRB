#!/usr/bin/env bash
# Cancel the OptiBRB SLURM job. SLURM kills all srun processes automatically.
#
# Usage: bash das5/kill.sh <jobid>
#   (jobid is printed by sbatch and shown in sbatch output / squeue)

if [ -z "${1:-}" ]; then
    echo "Usage: bash das5/kill.sh <jobid>"
    echo "  Find your job id with: squeue -u $USER"
    exit 1
fi

scancel "$1"
echo "Cancelled job $1."
