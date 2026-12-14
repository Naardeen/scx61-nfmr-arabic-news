"""
Distributed training (Spark MLlib) for Arabic news classification.

Run (local test, no cluster):
  spark-submit --master local[2] src/distributed/train.py \
      --data data/sample/sample.csv --normalize --out models/spark

Run (cluster, from the repo folder):
  bash run.sh distributed 4 --data /app/data/news.csv --normalize --out models/spark

The number of cores/workers is NOT set in this file. run.sh decides it with
--total-executor-cores N (Spark stores it as spark.cores.max). We only READ it.
The last line printed is always:  TOTAL TIME: <seconds>s
"""
import argparse
import json
import os
import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, BooleanType
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import Tokenizer, HashingTF, IDF, StringIndexer
from pyspark.ml.classification import LogisticRegression, NaiveBayes, LinearSVC, OneVsRest

# ---------------------------------------------------------------------------
# Shared code (written by Farah): same normalize + same md5 split as the serial
# version, so the two versions are compared on exactly the same data.
# We import the files as top-level modules AND ship them to the workers with
# addPyFile (below), so it works even if the repo path differs on the nodes.
# ---------------------------------------------------------------------------
COMMON_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "common")
COMMON_DIR = os.path.abspath(COMMON_DIR)
sys.path.insert(0, COMMON_DIR)
import normalize as norm_module   # src/common/normalize.py -> normalize(text)
import split as split_module      # src/common/split.py     -> is_test(text)


REPO_ROOT = os.path.abspath(os.path.join(COMMON_DIR, "..", ".."))


def repo_path(path):
    """Relative paths are taken from the repo root, so it works from any folder.
    (On the cluster the repo is mounted at /app on every node.)"""
    return path if os.path.isabs(path) else os.path.join(REPO_ROOT, path)


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--data", required=True, help="CSV with columns text,label")
    p.add_argument("--normalize", action="store_true", help="apply Arabic normalization")
    p.add_argument("--out", default="models/spark", help="where to save the models")
    p.add_argument("--results", default="results/metrics_spark.json")
    p.add_argument("--num-features", type=int, default=2 ** 18)
    args = p.parse_args()
    args.data = repo_path(args.data)
    args.out = repo_path(args.out)
    args.results = repo_path(args.results)
    return args


def f1_report(pred_df, labels):
    """Macro-F1 + per-class F1 from the confusion counts (one pass over the data)."""
    counts = pred_df.groupBy("label_idx", "prediction").count().collect()
    n = len(labels)
    tp = [0] * n
    fp = [0] * n
    fn = [0] * n
    total = 0
    correct = 0
    for row in counts:
        true_c, pred_c, c = int(row["label_idx"]), int(row["prediction"]), row["count"]
        total += c
        if true_c == pred_c:
            tp[true_c] += c
            correct += c
        else:
            fn[true_c] += c
            fp[pred_c] += c
    per_class = {}
    for i, name in enumerate(labels):
        precision = tp[i] / (tp[i] + fp[i]) if (tp[i] + fp[i]) else 0.0
        recall = tp[i] / (tp[i] + fn[i]) if (tp[i] + fn[i]) else 0.0
        f1 = 2 * precision * recall / (precision + recall) if (precision + recall) else 0.0
        per_class[name] = f1
    return {
        "macro_f1": sum(per_class.values()) / n,
        "accuracy": correct / total if total else 0.0,
        "per_class_f1": per_class,
    }


def main():
    t_start = time.time()
    args = parse_args()
    spark = SparkSession.builder.appName("nfmr-arabic-news-spark").getOrCreate()
    sc = spark.sparkContext
    sc.setLogLevel("WARN")

    # send the shared python files to every worker (needed by the UDFs below)
    sc.addPyFile(os.path.join(COMMON_DIR, "normalize.py"))
    sc.addPyFile(os.path.join(COMMON_DIR, "split.py"))

    # total cores given by run.sh (--total-executor-cores N -> spark.cores.max).
    # We only read it. In local mode it is not set, so we use Spark's default.
    total_cores = int(sc.getConf().get("spark.cores.max", str(sc.defaultParallelism)))
    # partitions = 2 tasks per core, so every core always has work
    num_partitions = total_cores * 2
    spark.conf.set("spark.sql.shuffle.partitions", str(num_partitions))

    # ---------------- 1) load -----------------
    df = (spark.read.option("header", True)
          .option("multiLine", True).option("escape", '"')
          .csv(args.data)
          .select("text", "label")
          .dropna())

    # ---------------- 2) split FIRST, on the ORIGINAL text -----------------
    # The serial version hashes (md5) the original text, so we must do the same:
    # if we normalized first, some articles would land in the other set.
    is_test_udf = F.udf(lambda t: bool(split_module.is_test(t)), BooleanType())
    df = df.withColumn("is_test", is_test_udf("text"))

    # Optional validation set: used only if split.py defines is_val(text).
    # Without it, Spark trains on train+validation together (everything except test).
    has_val = hasattr(split_module, "is_val")
    if has_val:
        is_val_udf = F.udf(lambda t: bool(split_module.is_val(t)), BooleanType())
        df = df.withColumn("is_val", F.when(F.col("is_test"), False).otherwise(is_val_udf("text")))
    else:
        df = df.withColumn("is_val", F.lit(False))

    # ---------------- 3) normalize (only after the split is decided) -----------------
    if args.normalize:
        normalize_udf = F.udf(lambda t: norm_module.normalize(t), StringType())
        df = df.withColumn("text", normalize_udf("text"))

    cols = ["is_test", "is_val"]
    train_df = df.filter(~F.col("is_test") & ~F.col("is_val")).drop(*cols).repartition(num_partitions)
    val_df = df.filter(F.col("is_val")).drop(*cols).repartition(num_partitions) if has_val else None
    test_df = df.filter(F.col("is_test")).drop(*cols).repartition(num_partitions)

    # label text -> number (0..6). Only a mapping, so we fit it on all labels.
    indexer = StringIndexer(inputCol="label", outputCol="label_idx").fit(df)
    labels = list(indexer.labels)

    # ---------------- 4) features: Tokenizer -> HashingTF -> IDF -----------------
    # 3 stages. IDF is fitted on the TRAIN set only (no leakage from test).
    feature_pipeline = Pipeline(stages=[
        Tokenizer(inputCol="text", outputCol="words"),
        HashingTF(inputCol="words", outputCol="tf", numFeatures=args.num_features),
        IDF(inputCol="tf", outputCol="features"),
    ])

    t0 = time.time()
    feature_model = feature_pipeline.fit(train_df)
    train_feat = indexer.transform(feature_model.transform(train_df)).select("features", "label_idx").cache()
    test_feat = indexer.transform(feature_model.transform(test_df)).select("features", "label_idx").cache()
    val_feat = (indexer.transform(feature_model.transform(val_df)).select("features", "label_idx").cache()
                if has_val else None)
    n_train, n_test = train_feat.count(), test_feat.count()   # count() forces the work now
    n_val = val_feat.count() if has_val else 0
    feature_seconds = time.time() - t0

    # ---------------- 5) three models -----------------
    models = {
        "logistic_regression": LogisticRegression(featuresCol="features", labelCol="label_idx", maxIter=20),
        "naive_bayes": NaiveBayes(featuresCol="features", labelCol="label_idx", modelType="multinomial"),
        # LinearSVC is binary only in Spark, so OneVsRest trains one SVC per class
        "linear_svc": OneVsRest(featuresCol="features", labelCol="label_idx",
                                classifier=LinearSVC(maxIter=20)),
    }

    results = {}
    for name, estimator in models.items():
        t1 = time.time()
        model = estimator.fit(train_feat)
        fit_seconds = time.time() - t1

        test_report = f1_report(model.transform(test_feat), labels)
        train_report = f1_report(model.transform(train_feat), labels)   # to check overfitting
        val_report = f1_report(model.transform(val_feat), labels) if has_val else None

        # same meaning as the serial file: gap = train F1 - validation F1
        # (if there is no validation set, we use the test set and say so)
        compare = val_report if has_val else test_report
        results[name] = {
            "macro_f1": test_report["macro_f1"],
            "per_class_f1": test_report["per_class_f1"],
            "train_macro_f1": train_report["macro_f1"],
            "validation_macro_f1": val_report["macro_f1"] if has_val else None,
            "test_macro_f1": test_report["macro_f1"],
            "overfit_gap": train_report["macro_f1"] - compare["macro_f1"],
            "overfit_gap_basis": "validation" if has_val else "test",
            "accuracy": test_report["accuracy"],
            "fit_seconds": fit_seconds,
        }
        print(f"[{name}] test macro_f1={test_report['macro_f1']:.4f} "
              f"train macro_f1={train_report['macro_f1']:.4f} fit={fit_seconds:.1f}s")

        # save one full PipelineModel (tokenizer + tf + idf + classifier) for the web app
        full = PipelineModel(stages=feature_model.stages + [model])
        full.write().overwrite().save(os.path.join(args.out, name))

    # label order is needed to turn prediction numbers back into names
    os.makedirs(args.out, exist_ok=True)
    with open(os.path.join(args.out, "labels.json"), "w", encoding="utf-8") as f:
        json.dump(labels, f, ensure_ascii=False)

    # ---------------- 6) write metrics -----------------
    os.makedirs(os.path.dirname(args.results) or ".", exist_ok=True)
    with open(args.results, "w", encoding="utf-8") as f:       # same keys as metrics_serial.json
        json.dump(results, f, ensure_ascii=False, indent=2)
    run_info = {
        "engine": "spark",
        "normalize": args.normalize,
        "total_cores": total_cores,
        "partitions": num_partitions,
        "num_features": args.num_features,
        "n_train": n_train,
        "n_validation": n_val,
        "n_test": n_test,
        "feature_seconds": feature_seconds,
    }
    run_path = os.path.join(os.path.dirname(args.results), "run_spark.json")
    with open(run_path, "w", encoding="utf-8") as f:
        json.dump(run_info, f, ensure_ascii=False, indent=2)
    print(f"wrote {args.results}")
    spark.stop()
    # keep this as the LAST printed line (the benchmark script reads it)
    print(f"TOTAL TIME: {time.time() - t_start:.1f}s")


if __name__ == "__main__":
    main()
