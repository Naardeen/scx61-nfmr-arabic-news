# Break & Fix: Spark job that hangs with a healthy cluster

> Spark version of the Week-2 Break Kit (the kit's MPI deadlock has the same shape: everything looks healthy, the job never finishes, nothing prints an error).
> **How to use:** run `bash run.sh break`, then fill the sections below IN ORDER. Write the hypotheses BEFORE asking any AI.

## 1. Symptom (what we saw, copy from the terminal)
- `docker compose ps`: all 5 containers healthy; `bash run.sh workers`: 4 workers ALIVE.
- `spark-submit` prints `Initial job has not accepted any resources; check your cluster UI ...` again and again, and never finishes.
- No exception, no crash, no non-zero exit code.

## 2. Our hypotheses (WRITTEN BEFORE ANY AI)  <- team fills this in
| # | Hypothesis | Test that would confirm or kill it | Result |
|---|------------|-------------------------------------|--------|
| H1 | | | |
| H2 | | | |
| H3 | | | |

Evidence commands: `bash break/diagnose.sh`, Spark UI http://localhost:8080 (look at the app's State / Cores / Memory per Executor), `benchmarks/logs/break_job.log`.

## 3. AI Round 1 (ask for claims, then verify each one yourself)
| Claim | Verified how | True / False |
|-------|--------------|--------------|
| A | | |
| B | | |
| C | | |

## 4. Root cause  <- one sentence, backed by the evidence above
(Hint for the discussion, not the answer: compare "executor memory asked" with "memory per worker" in the diagnose output.)

## 5. Fix and verification
- Fix: ...
- Verification: `bash run.sh fix` must print `PASS`. Paste the output here.

## 6. Prevention (optional)
What check could stop this mistake before the job is submitted?
