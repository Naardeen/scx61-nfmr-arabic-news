#!/usr/bin/env bash
# OUR EXTENSION: fault tolerance. Run the same long job twice on 4 workers:
#   1) normal run (baseline)   2) kill one worker container while the job is running
# Then check: is the answer still correct, and how much slower was it?
#
# usage (from the repo root):  bash run.sh fault
# knobs: TASKS=48 TASK_SLEEP=2 KILL_AFTER_TASKS=8 VICTIM=node3 EXEC_MEM=1g DRIVER_MEM=1g
set -u
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1

MASTER=spark://node0:7077
TASKS=${TASKS:-48}
TASK_SLEEP=${TASK_SLEEP:-2}
KILL_AFTER_TASKS=${KILL_AFTER_TASKS:-8}   # kill only after this many tasks have finished (job is really running)
VICTIM=${VICTIM:-node3}
SPARK_MEM="--executor-memory ${EXEC_MEM:-1g} --driver-memory ${DRIVER_MEM:-1g}"
mkdir -p benchmarks/logs
OUT=benchmarks/fault_results.csv

alive() {
  docker compose exec -T node0 python3 -c "import json,urllib.request as u;d=json.load(u.urlopen('http://localhost:8080/json'));print(len([w for w in d['workers'] if w['state']=='ALIVE']))" 2>/dev/null | tr -d '\r'
}

submit() {
  docker compose exec -T node0 spark-submit --master "$MASTER" $SPARK_MEM \
    --total-executor-cores 4 /app/benchmarks/fault_job.py "$TASKS" "$TASK_SLEEP"
}

total_of()  { grep -o 'TOTAL TIME: [0-9.]*' "$1" | tail -1 | awk '{print $3}'; }
result_of() { grep -o 'RESULT: [A-Z]*' "$1" | tail -1 | awk '{print $2}'; }

echo "== Workers alive before we start: $(alive) (need 4) =="
if [ "$(alive)" != "4" ]; then echo "Need 4 ALIVE workers. Run: bash run.sh up"; exit 1; fi

echo "== 0/2  Warm-up (small job, so the baseline is not a cold start) =="
docker compose exec -T node0 spark-submit --master "$MASTER" $SPARK_MEM --total-executor-cores 4 /app/benchmarks/fault_job.py 8 1 > benchmarks/logs/fault_warmup.log 2>&1

echo "== 1/2  Baseline run (no failure) =="
submit > benchmarks/logs/fault_baseline.log 2>&1
B_T=$(total_of benchmarks/logs/fault_baseline.log); B_R=$(result_of benchmarks/logs/fault_baseline.log)
echo "baseline: time=${B_T:-?}s result=${B_R:-NONE}"

echo "== 2/2  Failure run: kill $VICTIM once $KILL_AFTER_TASKS tasks have finished =="
: > benchmarks/logs/fault_failure.log
submit > benchmarks/logs/fault_failure.log 2>&1 &
JOB=$!
for _ in $(seq 1 300); do
  [ "$(grep -c 'Finished task' benchmarks/logs/fault_failure.log)" -ge "$KILL_AFTER_TASKS" ] && break
  kill -0 "$JOB" 2>/dev/null || break
  sleep 1
done
docker compose kill "$VICTIM" > /dev/null 2>&1       # SIGKILL = a crash, not a polite shutdown
echo "killed $VICTIM while the job was running; waiting for it to finish on the remaining workers..."
wait "$JOB"
F_T=$(total_of benchmarks/logs/fault_failure.log); F_R=$(result_of benchmarks/logs/fault_failure.log)
echo "with failure: time=${F_T:-?}s result=${F_R:-NONE}"
echo "evidence the failure really hit the job:"
LOST=$(grep -c "is now LOST\|removed: " benchmarks/logs/fault_failure.log)
grep -m2 "is now LOST\|removed: " benchmarks/logs/fault_failure.log | cut -c1-200
echo "executor-loss events in the job log: $LOST"

echo "== Bringing $VICTIM back =="
docker compose start "$VICTIM" > /dev/null 2>&1
for _ in $(seq 1 30); do [ "$(alive)" = "4" ] && break; sleep 2; done
echo "workers alive after restart: $(alive)"

{
  echo "scenario,total_time_s,result"
  echo "baseline,${B_T:-},${B_R:-NONE}"
  echo "killed_${VICTIM},${F_T:-},${F_R:-NONE}"
} > "$OUT"

echo
echo "================ FAULT-TOLERANCE SUMMARY ================"
cat "$OUT"
if [ -n "${B_T:-}" ] && [ -n "${F_T:-}" ]; then
  awk -v b="$B_T" -v f="$F_T" 'BEGIN{printf "slowdown: x%.2f (losing 1 of 4 workers: roughly x1.33 if CPU-bound; depends on when it was killed)\n", f/b}'
fi
if [ "${LOST:-0}" -eq 0 ]; then
  echo "VERDICT: INCONCLUSIVE - the job log shows no lost executor, so the kill did not hit the running job. Run again."; exit 2
elif [ "${B_R:-}" = "PASS" ] && [ "${F_R:-}" = "PASS" ]; then
  echo "VERDICT: PASS - the job finished with the correct answer even after $VICTIM was killed."
else
  echo "VERDICT: FAIL - see benchmarks/logs/fault_failure.log"; exit 1
fi
