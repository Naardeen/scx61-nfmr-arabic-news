#!/usr/bin/env bash
# BREAK (Spark version of the Week-2 deadlock kit).
# Same lesson as break_deadlock.sh: everything LOOKS healthy, yet the job never finishes, and nothing prints an error.
# Here the "bug" is a spark-submit asking for more executor memory than any worker owns.
#
# usage: bash run.sh break     (knobs: BREAK_MEM=6g  BREAK_TIMEOUT=60)
set -u
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
BREAK_MEM=${BREAK_MEM:-6g}
BREAK_TIMEOUT=${BREAK_TIMEOUT:-60}

echo "== Before: is the cluster healthy? =="
docker compose ps
echo "workers: $(docker compose exec -T node0 python3 -c "import json,urllib.request as u;d=json.load(u.urlopen('http://localhost:8080/json'));print(len([w for w in d['workers'] if w['state']=='ALIVE']),'ALIVE')" | tr -d '\r')"

echo
mkdir -p benchmarks/logs
echo "== Submitting the same cluster_check job, but with --executor-memory $BREAK_MEM (we wait ${BREAK_TIMEOUT}s) =="
docker compose exec -T node0 spark-submit --master spark://node0:7077 \
  --executor-memory "$BREAK_MEM" --driver-memory 1g --total-executor-cores 4 /app/benchmarks/cluster_check.py \
  > benchmarks/logs/break_job.log 2>&1 &
JOB=$!
for _ in $(seq 1 "$BREAK_TIMEOUT"); do
  kill -0 "$JOB" 2>/dev/null || break
  sleep 1
done

echo
if kill -0 "$JOB" 2>/dev/null; then
  echo "HANG REPRODUCED: still no result after ${BREAK_TIMEOUT}s, no crash, no error. Collecting evidence while it is stuck:"
  bash break/diagnose.sh
  echo "--- last Spark warning in the job log ---"
  grep -m1 "has not accepted any resources" benchmarks/logs/break_job.log
  # stop the stuck application inside node0 (killing our docker client alone would leave it running)
  docker compose exec -T node0 pkill -f cluster_check.py > /dev/null 2>&1
  kill "$JOB" 2>/dev/null
  echo
  echo "(stuck application stopped). Now find the root cause, write FAILURE_LOG.md, apply the fix, then: bash run.sh fix"
else
  wait "$JOB"; rc=$?
  echo "Job did NOT hang (exit code $rc). Is BREAK_MEM bigger than WORKER_MEM (default 2g)?"
fi
