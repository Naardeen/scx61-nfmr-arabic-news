# Spark MLlib pipeline (`src/distributed/`)

Owner: Mahmoud (`fathy999a`). File: `train.py`.

Trains three classifiers on Arabic news text with Spark MLlib, on the 4-worker cluster, and writes metrics and models.

## Run

From the repo root, with the cluster up (`bash run.sh up`, then `bash run.sh workers` prints `4 workers ALIVE`):

```
bash run.sh distributed 4 --data data/<file>.csv --normalize --out models/spark
```

- `4` is the number of cores. `run.sh` passes it to Spark as `--total-executor-cores`. The code never sets it.
- Remove `--normalize` to train without Arabic normalization.
- Relative paths are taken from the repo root (`/app` inside the containers).
- Without the cluster (quick local check): `spark-submit --master local[2] src/distributed/train.py --data <csv> --normalize`

Input: a CSV with the columns `text,label`.

## What it does

1. **Read** the CSV and drop empty rows.
2. **Split** train/test with the shared md5 rule in `src/common/split.py`, on the original text (before normalization), exactly like the serial version, so both use the same test set.
3. **Normalize** (only with `--normalize`): calls `normalize()` from `src/common/normalize.py`, the same function the serial version uses.
4. **Features** (3 stages, fitted on the train set only):
   - `Tokenizer`: splits the text into words.
   - `HashingTF`: turns words into a count vector (2^18 features by default, `--num-features` changes it).
   - `IDF`: down-weights words that appear in many documents.
5. **Models** (all trained on the same cached features):
   - Logistic Regression
   - Naive Bayes (multinomial)
   - Linear SVC wrapped in `OneVsRest` (Spark's LinearSVC is binary only, so it trains one SVC per category)
6. **Metrics** for every model, on train and test (and validation when available). The train-vs-validation/test gap is the overfitting check.

## Partitions

`partitions = total cores x 2`. The core count is read from `spark.cores.max` (set by `run.sh`); in local mode Spark's default is used. With 4 cores we get 8 partitions, so every core always has tasks. The features are cached once, so the three models do not recompute them.

## Output

- `results/metrics_spark.json`: same layout as `results/metrics_serial.json`. One entry per model (`logistic_regression`, `naive_bayes`, `linear_svc`) with `macro_f1` (test), `per_class_f1`, `train_macro_f1`, `validation_macro_f1`, `test_macro_f1`, `overfit_gap`, `fit_seconds` (plus `accuracy` and `overfit_gap_basis`).
- `results/run_spark.json`: how the run was set up (`normalize`, `total_cores`, `partitions`, `n_train`, `n_validation`, `n_test`, `feature_seconds`).
- `models/spark/<model>/`: the full saved pipeline (tokenizer, TF, IDF, classifier). `models/spark/labels.json` maps the predicted number back to the category name.
- The last printed line is always `TOTAL TIME: <seconds>s`.

Validation set: if `src/common/split.py` defines `is_val(text)`, Spark uses it and reports `validation_macro_f1`, and `overfit_gap` = train F1 - validation F1 (like the serial file). If it does not, Spark trains on train + validation together, `validation_macro_f1` is `null`, and `overfit_gap` is train F1 - test F1 (`overfit_gap_basis` says which one was used).

For the web page: apply `normalize()` to the input text first if the model was trained with `--normalize`, load a model with `PipelineModel.load`, and use `labels.json` to get the category name.

## Notes

- `WARN ... task of very large size` messages are normal. The model weights (7 categories x 2^18 features) are sent with the tasks. Lower `--num-features` if it gets slow.
- Tested so far: local mode and the 4-worker cluster, on small synthetic data only. Real SANAD results are not in this file yet.
