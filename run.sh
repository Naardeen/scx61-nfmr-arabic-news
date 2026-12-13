#!/usr/bin/env bash
# One entry point for the SCx61 NFMR project
set -e

cd "$(dirname "$0")"
export MSYS_NO_PATHCONV=1

MASTER=spark://node0:7077
SPARK_MEM="--executor-memory ${EXEC_MEM:-1g} --driver-memory ${DRIVER_MEM:-1g}"

x() {
    docker compose exec -T -w /app node0 "$@"
}

case "$1" in
    up)
        docker compose up -d --build
        echo "Spark UI: http://localhost:8081"
        ;;
    status)
        docker compose ps
        ;;
    workers)
        x python3 -c "import json,urllib.request as u; d=json.load(u.urlopen('http://localhost:8080/json')); print(len([w for w in d['workers'] if w['state']=='ALIVE']), 'workers ALIVE')"
        ;;
    check)
        x spark-submit --master "$MASTER" $SPARK_MEM --total-executor-cores 4 /app/benchmarks/cluster_check.py
        ;;
    ssh-test)
        x ssh node1 hostname
        ;;
    serial)
        shift
        x env PYTHONPATH=/app python /app/src/serial/train.py "$@"
        ;;
    distributed)
        echo "Distributed training is not implemented yet."
        echo "src/distributed/train.py is missing."
        exit 1
        ;;
    bench)
        shift
        bash benchmarks/run_benchmarks.sh "$@"
        ;;
    test)
        x python /app/tests/test_correctness.py
        ;;
    fault)
        bash benchmarks/fault_tolerance.sh
        ;;
    break)
        bash break/break_spark.sh
        ;;
    fix)
        bash break/verify_fix.sh
        ;;
    down)
        docker compose down
        ;;
    *)
        echo "usage: bash run.sh up|status|workers|check|ssh-test|serial|distributed|bench|test|fault|break|fix|down"
        exit 1
        ;;
esac
