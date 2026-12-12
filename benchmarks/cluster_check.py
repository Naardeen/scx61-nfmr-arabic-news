"""Proof that tasks run on different workers (not the ML pipeline)."""
import socket
import time

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("cluster-check").getOrCreate()


def host(_):
    time.sleep(1)
    return socket.gethostname()


hosts = spark.sparkContext.parallelize(range(16), 16).map(host).collect()
print("Tasks per worker:", {h: hosts.count(h) for h in sorted(set(hosts))})
spark.stop()
