# UCB Committee Optimizer

Learns which BRB processes are slow or Byzantine and selects better committees over time using Upper Confidence Bound (UCB) bandit optimization with ridge regression.

## Requirements

```bash
python -m venv .env

source .env/bin/activate

pip install -r requirements.txt
```

## Usage

The optimizer works in a manual loop:

1. **Run a BRB epoch** with the current committee configuration:
   ```bash
   cd ../test
   go run . -runs=1 -config=configs/config_optibrb.json
   ```

2. **Collect the results** — grab the latency CSV from the test logs and the committee vector you used.

3. **Add epoch data** — open `learning.py` and append a new entry to the `EPOCHS` list:
   ```python
   {
       "committee": [1, 0, 1, 1, 1, 1, 0],  # which processes were in committees
       "latencies_csv": """\
   process,broadcast_id,latency_ms
   node-0,node-2:0,1.46
   node-1,node-2:0,1.05
   ...""",
   },
   ```

4. **Run the optimizer**:
   ```bash
   python learning.py
   ```

5. **Use the output** — the script prints:
   - Per-process latency impact estimates (`beta`)
   - UCB scores (lower = better)
   - New committee assignments and a committee vector to use for the next epoch

6. **Repeat** from step 1 with the new committee configuration.

## Configuration

At the top of `learning.py`:

| Parameter | Default | Description |
|-----------|---------|-------------|
| `N` | 7 | Total number of processes |
| `f` | 1 | Max Byzantine processes |
| `C_EXPLORE` | 1.0 | UCB exploration constant (higher = more exploration) |
| `LAMBDA_REG` | 1.0 | Ridge regression regularization (higher = more conservative) |
