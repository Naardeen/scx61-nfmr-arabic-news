# Arabic news classification on a 4-worker Spark cluster

## Team
SCx61 Distributed Computing, BFCAI Benha University, Fall 2026. Team NFMR.

| Name | GitHub |
|---|---|
| Nardeen | Naardeen |
| Farah | Farahhassan879 |
| Mahmoud | fathy999a |
| David | davidgeorgefakhry308 |
| Rahma | Rahma-101 |

## Demo
TODO

## The problem
Arabic has many spelling variants for the same word. Examples: the letter alef is written as أ, إ, آ or ا; the endings ة and ه are often swapped; ى and ي are mixed; diacritics (tashkeel) and the stretching character tatweel (ـ) are optional. A classifier that treats each variant as a different word splits its evidence and learns less. We keep the raw text in both pipelines, so the F1 we report is what the engines achieve on those strings; the comparison isolates the engine.

**Task.** Classify Arabic news articles into 7 categories: Culture, Finance, Medical, Politics, Religion, Sports, Tech. Dataset: SANAD (Einea, Elnagar & Al-Debsi, 2019).

**Approach.**
1. A Spark MLlib pipeline: tokenizer, TF-IDF features, then a classifier.
2. Compare three classifiers: Logistic Regression, Naive Bayes and Linear SVC (OneVsRest in Spark, because Spark's LinearSVC is binary only).
3. Report macro-F1 and F1 per category, and pick the best model.
4. Run it on a Spark cluster with 4 workers, measure speedup with 1, 2 and 4 workers, and compare it with a serial baseline.

Arabic normalization is applied in both pipelines (serial and Spark), so the two engines see the same text. We also trained Spark without normalization to measure its effect: it changes the test macro-F1 by only about 0.001 to 0.002 (LinearSVC: 0.9405 without, 0.9425 with).

**Honest evaluation.** The data is split into train, validation and test sets with a deterministic split (md5 of the text), so the serial and the Spark versions use exactly the same split. We compare train and test F1 to show the models do not overfit.

Related work: Larkey et al. on Arabic stemming and normalization for retrieval.

## Architecture
Five containers built from the same Week 1 course image (sshd, shared key, Debian) plus Java and PySpark:

```
            Docker network "clusternet"
 node0  = Spark master (port 7077, UI 8080) + sshd, spark-submit (the driver) runs here
 node1  = Spark worker, 1 core  + sshd
 node2  = Spark worker, 1 core  + sshd
 node3  = Spark worker, 1 core  + sshd
 node4  = Spark worker, 1 core  + sshd
 the repo folder is mounted at /app in every container
```

The number of workers used by a job is set from outside with `spark-submit --total-executor-cores N` (each worker has 1 core), so the code never hard-codes it. The Week 1 SSH setup still works: `bash run.sh ssh-test` runs `ssh node1 hostname` from node0.

![Architecture](docs/architecture.png)

The same source folder is mounted at `/app` in all five containers. `node0` runs the Spark master and the driver (`spark-submit`); `node1..node4` each expose one core. `run.sh` decides how many cores a job may use, so the code never hard-codes the cluster size. The serial baseline and the Spark job read the same `data/sanad.csv` and apply the same md5 split, so the comparison is fair.

## Quick start
Requirements: Docker Desktop and Git Bash (or any bash). Run everything from the repo root.

```bash
bash run.sh up        # build the image and start 1 master + 4 workers (first build is slow: PySpark download)
bash run.sh status    # 5 containers should be "healthy"
bash run.sh workers   # prints: 4 workers ALIVE
bash run.sh check     # 16 tasks spread over the workers; prints "Tasks per worker"
bash run.sh ssh-test  # Week 1 check: ssh node0 -> node1
bash run.sh down      # stop everything
```

Spark UI: http://localhost:8080

![Spark UI with 4 workers](docs/screenshots/spark-ui-4-workers.png)
![Tasks per worker](docs/screenshots/cluster-check-tasks-per-worker.png)

Memory: Docker Desktop (WSL2) limits the total memory of all containers. If jobs are slow, raise it in `.wslconfig`, or lower the per-worker memory: `WORKER_MEM=1g EXEC_MEM=768m bash run.sh up`. `EXEC_MEM` must stay at or below `WORKER_MEM` (see "What broke").

Other commands (available once the data, serial and Spark code are merged): `bash run.sh serial`, `bash run.sh distributed N`, `bash run.sh bench`, `bash run.sh test`.

### Data

SANAD is not in the repository (it is ~180 MB and licensed CC BY 4.0). Two ways to get `data/sanad.csv`, which must have the columns `text,label`:

- **Full corpus (the numbers in this README).** Download the text files from [Mendeley Data](https://data.mendeley.com/datasets/57zpx667y9/2), unpack them under `data/raw/<Category>/`, then run:

  ```bash
  python data/convert.py     # text files -> data/sanad_original.csv
  python data/clean.py       # removes duplicates and conflicting labels -> data/sanad.csv (194,299 rows)
  ```

- **Quick sample (45,500 rows).** `python data/download.py` downloads `Mouwiya/SANAD` from HuggingFace and writes `data/sanad.csv`. It is faster but smaller than the corpus used for `results/metrics_serial.json`, so the numbers will differ.

### Training

```bash
bash run.sh up                 # first build is slow: PySpark download
bash run.sh workers            # 4 workers ALIVE
bash run.sh serial             # -> results/metrics_serial.json + models/serial/
bash run.sh distributed 4 --data data/sanad.csv --out models/spark
                               # -> results/metrics_spark.json + models/spark/
```

Both the Spark job and the serial baseline train on the raw text, so the comparison is like-for-like.

Presentation: [docs/slides.pdf](docs/slides.pdf) (10 slides).

## Results

Full SANAD corpus (**194,299** articles after cleaning, same deterministic md5 split).

| Model | Serial macro-F1 (100k TF-IDF features) | Spark macro-F1, raw text (16k HashingTF features, 4 workers) |
|---|---:|---:|
| Logistic Regression | 0.9544 | 0.9295 |
| Naive Bayes | 0.9296 | 0.9083 |
| Linear SVC | 0.9581 | 0.9405 |

Both engines rank the models in the same order: **Linear SVC > Logistic Regression > Naive Bayes**.

Notes:
- The Spark numbers above are the **raw (no-normalization)** run, which matches the project pipeline (the text is used as-is). Command: `bash run.sh distributed 4 --data data/sanad.csv --num-features 16384` (450.7 s).
- Mahmoud also ran a comparison with normalization enabled (`--normalize`): LR 0.9303, NB 0.9090, SVC 0.9425 (644.5 s) — close to raw, but slower.
- Spark used **16,384** features while the serial baseline used **100,000** because of cluster memory limits; this feature-budget difference is the main reason the Spark F1 is below the serial baseline (not a bug in the split or the labels).
- Speedup measurements (1 / 2 / 4 workers) are still pending.

## Correctness

`tests/test_correctness.py` is a gate that runs without a cluster (it only needs the shared code and a local Spark session):

```bash
bash run.sh test
```

It checks the shared split (same md5 rule as the serial baseline, about 20% test, no train/validation/test overlap), the Spark macro-F1 implementation against scikit-learn, the schema of both metrics files, and that the saved serial and Spark models load and predict one of the seven categories. Checks that need an artifact which is not present yet are reported as `SKIP`, and any failed check makes the command exit non-zero.

## What broke and how we fixed it
Full write-up: [docs/FAILURE_LOG.md](docs/FAILURE_LOG.md). Evidence and our debugging notes: [break/debugging.md](break/debugging.md).

**Break (adapted from the Week 2 MPI Break Kit to Spark).** `bash run.sh break` submits the same job with `--executor-memory 6g` while each worker only has 2 GB. The cluster looks perfect (5 containers healthy, 4 workers ALIVE) but the job never finishes and prints no error, only a repeated warning "Initial job has not accepted any resources". The Spark master shows the application stuck in `WAITING` with 0 cores granted and 6144 MB asked per executor.

![Break evidence](docs/screenshots/break-hang-evidence.png)

Fix: keep the executor memory at or below the memory of one worker (`EXEC_MEM <= WORKER_MEM`). Verification: bash run.sh fix prints PASS (16/16 tasks ran on the workers, 4 per worker).
![Fix verified](docs/screenshots/break-fix-pass.png)

The shared files are never broken: the bad value lives only inside `break/break_spark.sh`, which runs only when asked.

## Our extension
**Fault tolerance: what happens if a worker dies in the middle of a job?** `bash run.sh fault` runs the same 48-task job twice on 4 workers: once normally, once with `node3` killed (`docker compose kill`, a crash, not a clean stop) after the first 8 tasks finished. Each task returns a partial sum, so the driver can check that the final answer is still exactly right. The script also checks the job log for lost-executor events; without them the run is reported INCONCLUSIVE instead of PASS.

| Scenario | Total time (s) | Result |
|---|---|---|
| Baseline, 4 workers | 112.50 | PASS |
| `node3` killed mid-job | 201.31 | PASS (3 executor-loss events in the log) |

Spark re-ran the lost tasks on the 3 surviving workers and returned the correct result. The worker came back after `docker compose start` and registered again.

![Fault-tolerance summary](docs/screenshots/fault-tolerance-summary.png)

Caution: these times were measured on a laptop where Docker has only about 2.7 GB of memory for all containers, so the absolute values are noisy (an earlier baseline took 90 s). Use them as proof of correctness, not as a performance measurement. Raw data: `benchmarks/fault_results.csv`, logs in `benchmarks/logs/`.

## Limitations and next steps
- The cluster runs on one machine (5 containers), so it shows the distributed design but not real network cost.
- Docker memory on a laptop is limited; large-data runs and the official benchmarks (1/2/4 workers) may need a stronger machine. We will state which machine produced the numbers.
- TODO: benchmark results, speedup chart and explanation (after the Spark pipeline is merged).

## Tech stack
Python, Docker, PySpark 3.5.3, scikit-learn 1.5.2.

## Acknowledgements
Course instructor and TA. Dataset: SANAD (Einea, Elnagar & Al-Debsi, 2019).
