#!/usr/bin/env bash
# Compare plusieurs triggers. Lancer le producteur en continu dans un autre terminal.
# Usage : ./run_experiments.sh chemin/vers/model
set -euo pipefail
MODEL="$1"
run=$(date +%Y%m%d-%H%M%S)
for s in 1 5 10; do
  python streaming_detection.py --model "$MODEL" --trigger "$s seconds" --duration 120 \
    --checkpoint "checkpoints/exp-$run-$s" --metrics "metrics-$run.csv"
done
python - "metrics-$run.csv" <<'PY'
import sys, pandas as pd
df = pd.read_csv(sys.argv[1])
df = df[df.batch_id > 0]  # le premier batch inclut le demarrage
print(df.groupby("trigger")[["rows", "processing_s", "rows_per_s", "latency_mean_s", "latency_max_s"]].mean().round(2))
PY
