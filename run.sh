#!/usr/bin/env bash
# One entry point: bash run.sh up | status | workers | check | ssh-test | serial | distributed N | bench | test | down
set -e
cd "$(dirname "$0")"
export MSYS_NO_PATHCONV=1            # Git Bash on Windows must not rewrite /app/... paths
MASTER=spark://node0:7077
x() { docker compose exec -T node0 "$@"; }

case "$1" in
  up)       docker compose up -d --build
            echo "Spark UI: http://localhost:8080  (wait ~30 s, then: bash run.sh workers)" ;;
  status)   docker compose ps ;;
  workers)  x python3 -c "import json,urllib.request as u;d=json.load(u.urlopen('http://localhost:8080/json'));print(len([w for w in d['workers'] if w['state']=='ALIVE']),'workers ALIVE')" ;;
  check)    x spark-submit --master $MASTER --total-executor-cores 4 /app/benchmarks/cluster_check.py ;;
  ssh-test) x ssh node1 hostname ;;
  serial)   shift; x python /app/src/serial/train.py "$@" ;;
  distributed) N="${2:?usage: bash run.sh distributed N [train.py args]}"; shift 2
            x spark-submit --master $MASTER --total-executor-cores "$N" /app/src/distributed/train.py "$@" ;;
  bench)    shift; bash benchmarks/run_benchmarks.sh "$@" ;;
  test)     x python /app/tests/test_correctness.py ;;
  down)     docker compose down ;;
  *)        echo "usage: bash run.sh up|status|workers|check|ssh-test|serial|distributed N|bench|test|down"; exit 1 ;;
esac
