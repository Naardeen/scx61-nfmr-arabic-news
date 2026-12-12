"""Long-running job for the fault-tolerance extension (not the ML pipeline).

Every task sleeps, then returns the sum of its own integer range. The driver adds
the partial sums and compares them with the closed-form answer, so we can prove
the RESULT is still correct even if a worker dies while the job is running.

usage: fault_job.py [N_TASKS=48] [TASK_SLEEP_SECONDS=2]
"""
import socket
import sys
import time

from pyspark.sql import SparkSession

N_TASKS = int(sys.argv[1]) if len(sys.argv) > 1 else 48
TASK_SLEEP = float(sys.argv[2]) if len(sys.argv) > 2 else 2.0
CHUNK = 100_000

spark = SparkSession.builder.appName("fault-job").getOrCreate()
sc = spark.sparkContext


def work(i):
    time.sleep(TASK_SLEEP)
    lo = i * CHUNK
    return (i, socket.gethostname(), sum(range(lo, lo + CHUNK)))


t0 = time.time()
results = sc.parallelize(range(N_TASKS), N_TASKS).map(work).collect()
elapsed = time.time() - t0

m = N_TASKS * CHUNK
expected = m * (m - 1) // 2
got = sum(r[2] for r in results)
ids_ok = sorted(r[0] for r in results) == list(range(N_TASKS))
hosts = [r[1] for r in results]

print("Tasks per worker:", {h: hosts.count(h) for h in sorted(set(hosts))})
print(f"checksum expected={expected} got={got}")
ok = got == expected and ids_ok
print("RESULT:", "PASS" if ok else "FAIL")
print(f"TOTAL TIME: {elapsed:.2f}s")
spark.stop()
sys.exit(0 if ok else 1)
