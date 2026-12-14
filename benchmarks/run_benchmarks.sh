#!/usr/bin/env bash
# Benchmarks: WORKER_COUNTS (default "1 2 4") x RUNS (default 3). Extra args go to src/distributed/train.py.
# The data path must be the path INSIDE the container (/app/...), e.g.:
#   bash run.sh bench --data /app/data/sanad.csv --normalize
# Knobs:  RUNS=2   WORKER_COUNTS="1 4"   WARMUP=0 (skip the warm-up run)
# "1" must stay in WORKER_COUNTS (speedup is measured against it).
# Writes benchmarks/results.csv (raw timings) and logs to benchmarks/logs/, then runs analyze.py.
set -u
cd "$(dirname "$0")/.."
mkdir -p benchmarks/logs
OUT=benchmarks/results.csv
RUNS=${RUNS:-3}
WORKER_COUNTS=${WORKER_COUNTS:-"1 2 4"}
WARMUP=${WARMUP:-1}

if [ "$WARMUP" = "1" ]; then
  echo "warm-up run (4 workers, not recorded)..."
  bash run.sh distributed 4 "$@" > benchmarks/logs/warmup.log 2>&1 || { echo "FAILED: warm-up (see benchmarks/logs/warmup.log)"; exit 1; }
fi

echo "workers,run,wall_s,train_s,time_s" > "$OUT"
for N in $WORKER_COUNTS; do
  for R in $(seq 1 "$RUNS"); do
    start=$(date +%s%N)
    bash run.sh distributed "$N" "$@" > "benchmarks/logs/w${N}_run${R}.log" 2>&1
    rc=$?
    end=$(date +%s%N)
    if [ "$rc" -ne 0 ]; then echo "FAILED: workers=$N run=$R (see benchmarks/logs/w${N}_run${R}.log)"; exit 1; fi
    ms=$(( (end - start) / 1000000 ))
    wall=$(printf "%d.%03d" $((ms / 1000)) $((ms % 1000)))
    # train.py prints "TOTAL TIME: 12.34s"; if it does not, we fall back to wall-clock time.
    train=$(grep -oE 'TOTAL TIME: [0-9.]+' "benchmarks/logs/w${N}_run${R}.log" | tail -1 | grep -oE '[0-9.]+$' || true)
    echo "$N,$R,$wall,${train:-},${train:-$wall}" >> "$OUT"
    echo "workers=$N run=$R wall=${wall}s train=${train:-n/a}"
  done
done
docker compose exec -T node0 python /app/benchmarks/analyze.py   # inside the container: it has pandas + matplotlib