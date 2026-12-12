#!/usr/bin/env bash
# Runs sshd (Week 1 behaviour) in the background, then the Spark process in the foreground.
set -e
/usr/sbin/sshd -e

export SPARK_WORKER_DIR=/tmp/spark-work
case "${SPARK_ROLE:-worker}" in
  master)
    exec "$SPARK_HOME/bin/spark-class" org.apache.spark.deploy.master.Master \
         --host "$(hostname)" --port 7077 --webui-port 8080
    ;;
  worker)
    exec "$SPARK_HOME/bin/spark-class" org.apache.spark.deploy.worker.Worker \
         --host "$(hostname)" --cores "${WORKER_CORES:-1}" --memory "${WORKER_MEM:-2g}" \
         "${SPARK_MASTER_URL:-spark://node0:7077}"
    ;;
  *) echo "unknown SPARK_ROLE=$SPARK_ROLE" >&2; exit 1 ;;
esac
