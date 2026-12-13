# Failure log — a Spark job that hangs while the cluster looks healthy

Owner: Rahma (`Rahma-101`) · Branch: `rahma-docs` · Kit: [`break/`](../break/) ·
Adapted from the Week 2 “Break Kit” (MPI deadlock) to Spark.

> **Order matters.** Write section 2 (the three hypotheses) **before** asking any AI.
> Then run the tests, then read section 5. Do not read the root cause first.

## 1. Symptom

The cluster is fully healthy, the job is submitted, and then nothing happens:
no exception, no crash, no non-zero exit code — it simply never finishes.

Evidence from the run on **2026-12-12** (`benchmarks/logs/break_job.log`):

```text
$ docker compose ps                     # all 5 containers: Up (healthy)
$ bash run.sh workers
4 workers ALIVE

$ bash run.sh break
== Submitting the same cluster_check job, but with --executor-memory 6g (we wait 60s) ==
HANG REPRODUCED: still no result after 60s, no crash, no error.
```

The driver log keeps repeating the same warning and never reaches the job:

```text
26/12/12 10:31:19 INFO SparkContext: Submitted application: cluster-check
26/12/12 10:31:19 INFO ResourceProfile: Default ResourceProfile created,
  executor resources: Map(memory -> ... amount: 6144 ...)
26/12/12 10:31:45 WARN TaskSchedulerImpl: Initial job has not accepted any resources;
  check your cluster UI to ensure that workers are registered and have sufficient resources
26/12/12 10:32:00 WARN TaskSchedulerImpl: Initial job has not accepted any resources; ...
26/12/12 10:32:15 WARN TaskSchedulerImpl: Initial job has not accepted any resources; ...
```

`break/break_spark.sh` stopped the stuck application after the timeout, so the
run ended cleanly — but the job itself never produced a single result.

Screenshots: [`docs/screenshots/break-hang-evidence.png`](screenshots/break-hang-evidence.png)
(cluster healthy + stuck warning) and the “before” part of
[`docs/screenshots/break-fix-pass.png`](screenshots/break-fix-pass.png).

## 2. Hypotheses (written before any AI)

The three causes I considered, in the order I ranked them:

| # | Hypothesis (why the job could hang without an error) | Test that confirms or kills it | Result |
|---|------------------------------------------------------|--------------------------------|--------|
| H1 | The job asks for more executor memory than any worker has, so it waits forever for memory that will never exist. | `bash run.sh break`, then `bash break/diagnose.sh` and the Spark UI: memory asked per executor vs memory offered by one worker. | Confirmed |
| H2 | The job's own code loops forever or is extremely slow, so the tasks start but never finish. | Did any task actually start? `grep "Starting task" benchmarks/logs/break_job.log`, the Stages page of the Spark UI, and `docker stats` for CPU usage. | Killed |
| H3 | The connection between the driver and the workers is broken, or the workers never registered with the master. | `bash run.sh workers`, `docker logs node0`, and the Workers page of the Spark UI — look for refused connections, LOST workers or retries. | Killed |

Useful evidence commands (already part of the kit):

```bash
bash break/diagnose.sh        # containers + workers + application state from Spark's view
docker compose ps             # what Docker thinks
bash run.sh workers           # how many workers are ALIVE
# Spark UI: http://localhost:8080  -> application State / Cores granted / memory asked
cat benchmarks/logs/break_job.log
docker stats --no-stream      # memory actually used by each container
```

## 3. Tests and observations

I re-ran the break on **2026-12-13** with the cluster up and pasted the output
below (the same behaviour is recorded in `benchmarks/logs/break_job.log`).

| # | Command | Observed output | Verdict |
|---|---------|-----------------|---------|
| H1 | `bash run.sh break` + `bash break/diagnose.sh` (re-ran the same `spark-submit … --executor-memory 6g` on 2026-12-13) | `cluster-check  state=WAITING  cores granted=0  executor memory asked=6144 MB` while every worker shows `ALIVE  cores 0/1  mem 0/2048 MB`; the driver log repeats `WARN TaskSchedulerImpl: Initial job has not accepted any resources` every 15 s. | **Confirmed** — 6144 MB is asked, no worker offers more than 2048 MB, so 0 cores are ever granted. |
| H2 | `grep -c "Starting task" benchmarks/logs/break_job.log` + `docker stats --no-stream` | `0` matches: `INFO TaskSchedulerImpl: Adding task set 0.0 with 16 tasks resource profile 0` is followed by **no** `Starting task` line. CPU stays at `0.14 %–7.9 %` and memory at `~100–525 MiB / 7.6 GiB` per container (idle). | **Killed** — no task ever starts, so none of my job code is running; nothing is spinning. |
| H3 | `bash run.sh workers` + `docker logs node0` + Spark UI → Workers | `4 ALIVE`; `Successfully created connection to node0/172.19.0.2:7077 after 19 ms`; `Connected to Spark cluster with app ID app-20261213181616-0001`; `Registered BlockManager BlockManagerId(driver, node0, 45277, None)`. No `Connection refused`, no `LOST`, no retry loop. | **Killed** — the driver reaches the master, the application registers, and all four workers are alive and seen by the master. |

What the kit itself already shows while the job is stuck
(`bash break/diagnose.sh`, Spark master's own view):

| Worker | State | Cores used | Memory used / total |
|---|---|---|---|
| node1 | ALIVE | 0 / 1 | 0 / 2048 MB |
| node2 | ALIVE | 0 / 1 | 0 / 2048 MB |
| node3 | ALIVE | 0 / 1 | 0 / 2048 MB |
| node4 | ALIVE | 0 / 1 | 0 / 2048 MB |

| Application | State | Cores granted | Executor memory asked |
|---|---|---|---|
| cluster-check | WAITING | 0 | 6144 MB |

## 4. Round with the AI (questions and answers, verbatim)

The three questions below and the answers are copied from my AI session as they
were written; for full disclosure, the questions were worded with the
assistant's help (see section 9). Every answer was then checked against the
commands and outputs in section 3 — an answer I could not check would not count
as evidence.

| # | Question asked | AI answer (verbatim) | How I verified it | True / False |
|---|----------------|----------------------|-------------------|--------------|
| A | Why does a Spark job hang with no error when the executor memory is bigger than the worker memory? | “Nothing is broken, so nothing throws: the scheduler simply cannot place a single task. The application stays in `WAITING` with 0 cores granted and the driver only repeats the warning *Initial job has not accepted any resources*.” | `bash break/diagnose.sh` showed `cluster-check  state=WAITING  cores granted=0  memory asked=6144 MB`, and the driver log repeated the warning every 15 s (section 3, H1). | True |
| B | What does “cores granted = 0” mean? | “The master has not given the application any CPU core yet, which means no executor was launched, so no task could run.” | Workers stayed at `cores 0/1` used and `grep -c "Starting task" benchmarks/logs/break_job.log` returned `0` (section 3, H2). | True |
| C | If a worker has 2 GB and the job asks for 6 GB, does Spark split the request between workers? | “No. One executor must fit inside one worker, so a 6 GB executor can never start on a 2 GB worker; the request waits forever. The fix is to ask for at most the worker memory — 1 GB in `run.sh`.” | With `--executor-memory 1g` the same job finished: `{'node1': 4, 'node2': 4, 'node3': 4, 'node4': 4}`, exit code 0; with `6g` it never started (section 3 and section 7). | True |

## 5. Root cause

**The job asked for 6144 MB per executor, but every worker only offers 2048 MB.**
No worker can ever satisfy that request, so Spark keeps the application in
`WAITING` with **0 cores granted** and repeats
“Initial job has not accepted any resources” forever. Nothing throws an
exception because nothing is broken in the code: the cluster is waiting for a
resource that will never exist. It only looks like a deadlock.

The mismatch comes from `break/break_spark.sh` (`BREAK_MEM=6g` by default)
while `docker-compose.yml` starts each worker with `WORKER_MEM=2g`.

## 6. Fix

Keep the executor memory at or below the memory of one worker:

```bash
# run.sh uses EXEC_MEM (default 1g); WORKER_MEM is set when the cluster starts (default 2g)
EXEC_MEM=1g WORKER_MEM=2g bash run.sh up
```

The broken value lives only in `break/break_spark.sh`, so the shared
`run.sh` and `docker-compose.yml` stay correct. This is also why the fix is a
configuration fix, not a code fix.

## 7. Verification

Run after the fix, on the same cluster (2026-12-13):

```text
$ bash run.sh fix
Tasks per worker: {'node1': 4, 'node2': 4, 'node3': 4, 'node4': 4}
PASS: job finished, 16/16 tasks ran on the workers
```

The underlying `spark-submit` exited with code `0` and the four workers ran
4 tasks each, so the sum is 16/16 — the job that used to hang now finishes in a
few seconds.

![Fix verified](screenshots/break-fix-pass.png)

## 8. Prevention

- Guard the submission: refuse to launch when `EXEC_MEM > WORKER_MEM`
  (a two-line check in `run.sh` or in `break/verify_fix.sh`).
- Before a real run, submit a 16-task smoke test (`bash run.sh check`) and
  confirm all workers get tasks.
- When a job produces no progress, check **Cores granted** and **memory asked**
  in the Spark UI before touching the code.
- Keep one owner for the memory knobs (`EXEC_MEM`, `WORKER_MEM`, `DRIVER_MEM`)
  and document the valid range in the README.

## 9. AI use log (what the AI was used for, and what it was not)

Section 2 is my own shortlist: I picked the three causes I thought were
plausible (memory, a loop in the code, a broken driver–worker connection),
ranked them, and said for each one which command would confirm or kill it.
Section 3 is the output of those commands on the real cluster. The AI was used
after that, for wording and formatting, and every claim it made was checked
against a command (section 4).

| Step | AI used? | What it helped with |
|---|---|---|
| H1–H3 (section 2) | Partly | The three causes and their ranking are mine; the AI only helped phrase them and put them in a table |
| Running the kit (section 3) | No | Commands executed on the cluster; outputs pasted as they appeared |
| Understanding the symptom | Yes | Only after the hypotheses; each claim verified in section 4 |
| Wording the questions (section 4) | Yes | The assistant helped word the three questions; I checked every answer with the commands in section 3 before marking it true |
| Fix and verification | No | Configuration change + `bash run.sh fix` |
| Writing this log / tests | Yes | Formatting and English wording, `tests/test_correctness.py`, README wording — reviewed by the owner |
