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
Demo video (3-5 min): link added here before submission.

Web page: type or upload Arabic news text and see the category from the serial model and from the distributed (Spark) model, with the time of each. See [Web app](#web-app).

## The problem
Arabic has many spelling variants for the same word. Examples: the letter alef is written as أ, إ, آ or ا; the endings ة and ه are often swapped; ى and ي are mixed; diacritics (tashkeel) and the stretching character tatweel (ـ) are optional. A classifier that treats each variant as a different word splits its evidence and learns less. We therefore normalize the text (same function in both pipelines, `src/common/normalize.py`) before the features are computed.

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

Other commands: `bash run.sh serial`, `bash run.sh distributed N [options]`, `bash run.sh bench [options]`, `bash run.sh test`, `bash run.sh fault`, `bash run.sh break`, `bash run.sh fix` (and `bash run.sh app` for the web page).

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
bash run.sh distributed 4 --data data/sanad.csv --normalize --num-features 16384 --out models/spark
                               # -> results/metrics_spark.json + models/spark/
```

The serial baseline always normalizes the text; the Spark job does the same when `--normalize` is passed, so the comparison is like-for-like. `--num-features 16384` is the feature budget our Spark results use (the default is 262,144, which needs much more memory). `models/spark/` is not committed (it is rebuilt by training).

Presentation: [docs/slides.pdf](docs/slides.pdf) (10 slides).

## Results

Full SANAD corpus (**194,299** articles after cleaning, same deterministic md5 split for both engines). All numbers are test macro-F1 and come from `results/metrics_serial.json`, `results/metrics_spark.json` and `results/metrics_spark_raw.json`.

| Model | Serial (100k TF-IDF features, normalized) | Spark (16k HashingTF features, normalized, 4 workers) | Spark, no normalization |
|---|---:|---:|---:|
| Logistic Regression | 0.9539 | 0.9303 | 0.9295 |
| Naive Bayes | 0.9297 | 0.9090 | 0.9083 |
| Linear SVC | **0.9588** | **0.9425** | 0.9405 |

Both engines rank the models in the same order: **Linear SVC > Logistic Regression > Naive Bayes**. The best model is **Linear SVC**.

**F1 per category (Linear SVC, test set).**

| Category | Serial | Spark |
|---|---:|---:|
| Culture | 0.9511 | 0.9284 |
| Finance | 0.9547 | 0.9402 |
| Medical | 0.9701 | 0.9560 |
| Politics | 0.9286 | 0.9106 |
| Religion | 0.9630 | 0.9416 |
| Sports | 0.9936 | 0.9890 |
| Tech | 0.9503 | 0.9315 |

Politics is the hardest category for both engines and Sports the easiest.

**Overfitting check (train macro-F1 minus validation macro-F1).**

| Model | Serial | Spark |
|---|---:|---:|
| Logistic Regression | 0.020 | 0.075 |
| Naive Bayes | 0.006 | 0.006 |
| Linear SVC | 0.040 | 0.037 |

Naive Bayes does not overfit. Linear SVC shows a mild gap (about 0.04) while its validation and test F1 are almost identical (0.9582 / 0.9588 serial, 0.9386 / 0.9425 Spark), so the model generalizes. Spark Logistic Regression is the one real case of overfitting: its train F1 is 0.9999 against 0.9252 on validation, so we do not recommend it.

Notes:
- Spark command: `bash run.sh distributed 4 --data data/sanad.csv --normalize --num-features 16384` (644.5 s for the three models; the run without `--normalize` took 450.7 s). These runs were made by Mahmoud.
- Normalization changes the Spark test macro-F1 by only about 0.001 to 0.002.
- Spark used **16,384** features while the serial baseline used **100,000**, because of cluster memory limits. This difference is the most likely reason why Spark is about 0.016 to 0.024 below the serial baseline; we did not run Spark with 100,000 features to confirm it.
- Speedup measurements (1 / 2 / 4 workers): see "Benchmarks" below.

## Benchmarks

`bash run.sh bench --data data/sanad.csv --normalize --num-features 16384` runs the Spark job with 1, 2 and 4 workers, 3 runs each (plus one warm-up run), and writes `benchmarks/results.csv`, `benchmarks/summary.csv` (median time, speedup, efficiency) and `docs/speedup.png`. `RUNS`, `WORKER_COUNTS` and `WARMUP` environment variables change the number of runs and workers.

Status: the real measurements are still pending. The laptop that hosts our cluster gives Docker only about 2.7 GB for all five containers; Spark jobs on it failed with `Cannot allocate memory` and Docker itself stopped answering, so the official 1 / 2 / 4 worker runs have to be made on a machine with more memory. The table and the speedup chart will be added here, together with the machine that produced them.

## Web app

`app/app.py` is a Streamlit page: paste one Arabic article, or upload a `.txt` file with one article per line, and it shows the category predicted by the serial model and by the distributed (Spark) model, side by side, with the time each one took. Both models receive the same normalized text.

Start it with `bash run.sh app` and open http://localhost:8501. The serial model is committed (`models/serial/`); the Spark model is produced by the training command above and is not committed (`models/spark/`), so train it first or copy it from a teammate.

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
- Docker memory on a laptop is limited: on a 2.7 GB setup Spark training failed (see "Benchmarks"). The official 1 / 2 / 4 worker measurements need a machine with more memory, and we state which machine produced them.
- The Spark model uses 16,384 hashed features against 100,000 TF-IDF features in the serial baseline (memory budget), which most likely costs about 0.016 to 0.024 macro-F1.
- Spark Logistic Regression overfits (train 0.9999, validation 0.9252); the recommended model is Linear SVC.

## Tech stack
Python, Docker, PySpark 3.5.3, scikit-learn 1.5.2.

## Acknowledgements
Course instructor and TA. Dataset: SANAD (Einea, Elnagar & Al-Debsi, 2019).
