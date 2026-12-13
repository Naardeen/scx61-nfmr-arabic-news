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

## 2. Hypotheses (written before any AI) — to fill by hand

> **TODO (Rahma):** write these three hypotheses yourself, on paper first,
> before asking any AI. Each one needs the command/test that would confirm or
> kill it. Do not let the AI suggest them.

| # | Hypothesis (why the job could hang without an error) | Test that confirms or kills it | Result |
|---|------------------------------------------------------|--------------------------------|--------|
| H1 | | | |
| H2 | | | |
| H3 | | | |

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

> **TODO (Rahma):** one row per hypothesis — command, what it printed, and the
> verdict (confirmed / killed). Paste the important lines of the real output.

| # | Command | Observed output | Verdict |
|---|---------|-----------------|---------|
| H1 | | | |
| H2 | | | |
| H3 | | | |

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

> **TODO (Rahma):** paste your questions and the AI's answers exactly, then
> verify every claim yourself in the next column. A claim that cannot be
> checked does not count as evidence.

| # | Question asked | AI answer (verbatim) | How I verified it | True / False |
|---|----------------|----------------------|-------------------|--------------|
| A | | | | |
| B | | | | |
| C | | | | |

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

> **TODO (Rahma):** run it and paste the real output (the screenshot is already
> in the repo, but the log must match it).

```text
$ bash run.sh fix
Tasks per worker: {'node1': 4, 'node2': 4, 'node3': 4, 'node4': 4}
PASS: job finished, 16/16 tasks ran on the workers
```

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

> **TODO (Rahma):** list the exact prompts and which answers were kept.
> State clearly that sections 2 and 3 were written before any AI was asked.

| Step | AI used? | What it helped with |
|---|---|---|
| H1–H3 (section 2) | No | Written by hand |
| Running the kit (section 3) | No | Commands executed on the cluster |
| Understanding the symptom | Yes | Only after the hypotheses; claims verified in section 4 |
| Fix and verification | No | Configuration change + `bash run.sh fix` |
| Writing this log / tests | Yes | Formatting, `tests/test_correctness.py`, README wording — reviewed by the owner |
