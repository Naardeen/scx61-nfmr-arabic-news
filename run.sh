#!/usr/bin/env bash
# One entry point: bash run.sh up | status | workers | check | ssh-test | serial | distributed N | bench | test | fault | break | fix | down
set -e
cd "$(dirname "$0")"
export MSYS_NO_PATHCONV=1            # Git Bash on Windows must not rewrite /app/... paths
MASTER=spark://node0:7077
# Memory knobs (docker only gives WSL2 a limited total): EXEC_MEM must be <= WORKER_MEM used in "up".
SPARK_MEM="--executor-memory ${EXEC_MEM:-1g} --driver-memory ${DRIVER_MEM:-1g}"
x() { docker compose exec -T node0 "$@"; }

case "$1" in
  up)       docker compose up -d --build
            echo "Spark UI: http://localhost:8080  (wait ~30 s, then: bash run.sh workers)" ;;
  status)   docker compose ps ;;
  workers)  x python3 -c "import json,urllib.request as u;d=json.load(u.urlopen('http://localhost:8080/json'));print(len([w for w in d['workers'] if w['state']=='ALIVE']),'workers ALIVE')" ;;
  check)    x spark-submit --master $MASTER $SPARK_MEM --total-executor-cores 4 /app/benchmarks/cluster_check.py ;;
  ssh-test) x ssh node1 hostname ;;
  serial)   shift; x bash -c 'cd /app && PYTHONPATH=/app python src/serial/train.py "$@"' _ "$@" ;;
  distributed) N="${2:?usage: bash run.sh distributed N [train.py args]}"; shift 2
            x spark-submit --master $MASTER $SPARK_MEM --total-executor-cores "$N" /app/src/distributed/train.py "$@" ;;
  bench)    shift; bash benchmarks/run_benchmarks.sh "$@" ;;
  test)     x bash -c 'cd /app && PYTHONPATH=/app python tests/test_correctness.py' ;;
  fault)    bash benchmarks/fault_tolerance.sh ;;
  break)    bash break/break_spark.sh ;;
  fix)      bash break/verify_fix.sh ;;
  app)      x bash -c 'cd /app && pip install -q -r app/requirements.txt && PYTHONPATH=/app streamlit run app/app.py --server.port 8501 --server.address 0.0.0.0 --server.headless true' ;;
  down)     docker compose down ;;
  *)        echo "usage: bash run.sh up|status|workers|check|ssh-test|serial|distributed N|bench|test|fault|break|fix|app|down"; exit 1 ;;
esac
