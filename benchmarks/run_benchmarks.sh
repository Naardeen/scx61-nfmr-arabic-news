#!/usr/bin/env bash
# 1, 2, 4 workers x 3 runs. Extra args go to src/distributed/train.py, e.g.:
#   bash benchmarks/run_benchmarks.sh --data data/sanad_full.csv
# Writes benchmarks/results.csv (raw timings) and logs to benchmarks/logs/.
set -u
cd "$(dirname "$0")/.."
mkdir -p benchmarks/logs
OUT=benchmarks/results.csv
echo "workers,run,wall_s,train_s,time_s" > "$OUT"
for N in 1 2 4; do
  for R in 1 2 3; do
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
