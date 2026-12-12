#!/usr/bin/env bash
# Verification after the fix: the job must finish and all 16 tasks must have run on the workers.
# usage: bash run.sh fix        (knob: EXEC_MEM=1g, must be <= WORKER_MEM)
set -u
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
OUT=$(timeout 180 docker compose exec -T node0 spark-submit --master spark://node0:7077 \
  --executor-memory "${EXEC_MEM:-1g}" --driver-memory 1g --total-executor-cores 4 /app/benchmarks/cluster_check.py 2>&1)
rc=$?
echo "$OUT" | grep 'Tasks per worker'
TOTAL=$(echo "$OUT" | grep 'Tasks per worker' | grep -o ': [0-9]*' | awk '{s+=$2} END{print s+0}')
if [ "$rc" -eq 0 ] && [ "${TOTAL:-0}" = "16" ]; then
  echo "PASS: job finished, 16/16 tasks ran on the workers"
else
  echo "FAIL: exit code $rc, tasks counted: ${TOTAL:-0} (expected 16)"; exit 1
fi
