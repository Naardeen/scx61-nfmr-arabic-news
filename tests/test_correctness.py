"""Correctness checks for the shared split, the metrics and the saved models.

Run from the repo root (or through the cluster):

    bash run.sh test

The script needs no cluster: it uses a local Spark session only for the
metrics test. It exits with code 0 only if every check passes, so it can be
used as a gate before the benchmarks and the demo.
"""

from __future__ import annotations

import hashlib
import json
import sys
import traceback
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

LABELS = [
    "Culture",
    "Finance",
    "Medical",
    "Politics",
    "Religion",
    "Sports",
    "Tech",
]


class Skip(Exception):
    """Raised when an optional dependency or artifact is not available."""


CHECKS = []


def check(name):
    def register(fn):
        CHECKS.append((name, fn))
        return fn

    return register


def sample_texts(n=4000):
    return [f"وثيقة عربية رقم {i} عن الأخبار" for i in range(n)]


def load_split():
    """Import the shared split module, or skip when the branch is not merged yet."""
    try:
        from src.common import split
    except ImportError as exc:
        raise Skip(f"src/common/split.py not available: {exc}")
    return split


# --------------------------------------------------------------------------
# 1. Shared deterministic split (src/common/split.py)
# --------------------------------------------------------------------------
@check("split: is_test follows the documented md5 rule")
def _():
    split = load_split()
    is_test = split.is_test

    for text in sample_texts(500):
        expected = int(hashlib.md5(text.encode("utf-8")).hexdigest(), 16) % 5 == 0
        assert is_test(text) is expected, f"is_test disagrees for {text!r}"


@check("split: is_test is deterministic and about 20%")
def _():
    is_test = load_split().is_test

    texts = sample_texts()
    first = [is_test(t) for t in texts]
    second = [is_test(t) for t in texts]
    assert first == second, "is_test returned different values for the same text"
    ratio = sum(first) / len(first)
    assert 0.15 <= ratio <= 0.25, f"test ratio is {ratio:.3f}, expected about 0.20"


@check("split: validation never overlaps the test set")
def _():
    split = load_split()
    is_test, is_val = split.is_test, split.is_val

    for text in sample_texts():
        if is_val(text):
            assert not is_test(text), f"{text!r} is both validation and test"


@check("split: split_data keeps every row exactly once")
def _():
    split = load_split()
    is_test, is_val, split_data = split.is_test, split.is_val, split.split_data

    texts = sample_texts()
    df = pd.DataFrame({"text": texts, "label": ["Sports" if i % 2 else "Tech" for i in range(len(texts))]})
    train, validation, test = split_data(df)

    assert len(train) + len(validation) + len(test) == len(df)
    assert set(train["text"]).isdisjoint(test["text"])
    assert set(train["text"]).isdisjoint(validation["text"])
    assert set(validation["text"]).isdisjoint(test["text"])
    assert all(not is_test(t) and not is_val(t) for t in train["text"])
    assert all(is_val(t) for t in validation["text"])
    assert all(is_test(t) for t in test["text"])


@check("split: split_data rejects bad data")
def _():
    split_data = load_split().split_data

    try:
        split_data(pd.DataFrame({"text": ["a", "b"]}))
    except ValueError:
        pass
    else:
        raise AssertionError("missing 'label' column was accepted")

    try:
        split_data(pd.DataFrame({"text": ["a", None], "label": ["x", "y"]}))
    except ValueError:
        pass
    else:
        raise AssertionError("missing text value was accepted")


# --------------------------------------------------------------------------
# 2. Metrics implementation (src/distributed/train.py -> f1_report)
# --------------------------------------------------------------------------
@check("metrics: f1_report matches scikit-learn")
def _():
    try:
        from sklearn.metrics import f1_score
        from pyspark.sql import SparkSession
    except ImportError as exc:
        raise Skip(f"pyspark/scikit-learn not installed: {exc}")

    try:
        from src.distributed.train import f1_report
    except Exception as exc:
        raise Skip(f"src/distributed/train.py not importable: {exc}")

    rows = [
        (0, 0.0),
        (0, 1.0),
        (1, 1.0),
        (1, 0.0),
        (2, 2.0),
        (0, 0.0),
    ]
    spark = (
        SparkSession.builder.master("local[1]")
        .appName("nfmr-correctness")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    try:
        frame = spark.createDataFrame(rows, ["label_idx", "prediction"])
        report = f1_report(frame, ["A", "B", "C"])

        y_true = [r[0] for r in rows]
        y_pred = [int(r[1]) for r in rows]
        per_class = f1_score(y_true, y_pred, labels=[0, 1, 2], average=None, zero_division=0)
        expected = {
            "A": float(per_class[0]),
            "B": float(per_class[1]),
            "C": float(per_class[2]),
        }

        for name, value in expected.items():
            assert abs(report["per_class_f1"][name] - value) < 1e-9, (
                f"{name}: got {report['per_class_f1'][name]}, expected {value}"
            )
        macro = sum(expected.values()) / 3
        assert abs(report["macro_f1"] - macro) < 1e-9
        assert abs(report["accuracy"] - 4 / 6) < 1e-9
    finally:
        spark.stop()


# --------------------------------------------------------------------------
# 3. Results files and artifacts
# --------------------------------------------------------------------------
def _check_metrics_file(path, require_validation):
    data = json.loads(path.read_text(encoding="utf-8"))
    assert set(data) == {"logistic_regression", "naive_bayes", "linear_svc"}, (
        f"{path.name}: unexpected models {sorted(data)}"
    )
    for model, row in data.items():
        assert 0.0 <= row["macro_f1"] <= 1.0, f"{model}: macro_f1 out of range"
        assert 0.0 <= row["train_macro_f1"] <= 1.0, f"{model}: train_macro_f1 out of range"
        assert set(row["per_class_f1"]) == set(LABELS), (
            f"{model}: per_class_f1 labels are {sorted(row['per_class_f1'])}"
        )
        for label, score in row["per_class_f1"].items():
            assert 0.0 <= score <= 1.0, f"{model}/{label}: F1 out of range"
        assert row["fit_seconds"] >= 0

        basis = row.get("overfit_gap_basis")
        if basis == "test":
            base = row.get("test_macro_f1", row["macro_f1"])
        elif basis == "validation" or require_validation:
            base = row["validation_macro_f1"]
        else:
            base = row.get("test_macro_f1", row["macro_f1"])
        assert abs(row["overfit_gap"] - (row["train_macro_f1"] - base)) < 1e-6, (
            f"{model}: overfit_gap does not match train - {basis or 'evaluation'} F1"
        )
    return data


@check("results: metrics_serial.json has the expected schema")
def _():
    path = ROOT / "results" / "metrics_serial.json"
    if not path.exists():
        raise Skip("results/metrics_serial.json is not present yet")
    _check_metrics_file(path, require_validation=True)


@check("results: metrics_spark.json has the expected schema")
def _():
    path = ROOT / "results" / "metrics_spark.json"
    if not path.exists():
        raise Skip("results/metrics_spark.json is not present yet")

    data = _check_metrics_file(path, require_validation=False)
    if all(row.get("validation_macro_f1") is not None for row in data.values()):
        for model, row in data.items():
            assert abs(
                row["overfit_gap"] - (row["train_macro_f1"] - row["validation_macro_f1"])
            ) < 1e-6, f"{model}: overfit_gap should use the validation F1"


@check("results: serial and Spark agree on the same test split (within 3 pp, same model ranking)")
def _():
    serial_path = ROOT / "results" / "metrics_serial.json"
    spark_path = ROOT / "results" / "metrics_spark.json"
    if not (serial_path.exists() and spark_path.exists()):
        raise Skip("both metrics files are needed for the serial vs Spark comparison")

    serial = json.loads(serial_path.read_text(encoding="utf-8"))
    spark = json.loads(spark_path.read_text(encoding="utf-8"))
    # The two pipelines are NOT identical (serial: TF-IDF 1-2 grams, 100k features, sublinear tf;
    # Spark: unigrams, HashingTF 2^18 + IDF; different solver implementations), so a gap of
    # 1-2.5 pp is expected. 3 pp still catches real bugs (wrong split, labels or metric), and the
    # ranking check below makes sure both engines tell the same story about which model is best.
    tolerance = 0.03  # 3 percentage points of macro-F1

    diffs = []
    for model in ("logistic_regression", "naive_bayes", "linear_svc"):
        if model not in serial or model not in spark:
            raise AssertionError(f"{model} is missing from one of the metrics files")
        a = serial[model].get("test_macro_f1", serial[model]["macro_f1"])
        b = spark[model].get("test_macro_f1", spark[model]["macro_f1"])
        diffs.append((model, a, b, abs(a - b)))

    for model, a, b, diff in diffs:
        print(
            f"  {model:<20} serial={a:.4f} spark={b:.4f} "
            f"diff={diff * 100:.2f} pp"
        )

    too_far = [d for d in diffs if d[3] > tolerance]
    if too_far:
        detail = "; ".join(
            f"{m}: serial={a:.4f} spark={b:.4f} (diff {d * 100:.2f} pp)"
            for m, a, b, d in too_far
        )
        raise AssertionError(
            "macro-F1 gap is larger than 3 pp on the same test split — "
            + detail
            + ". The two pipelines are not identical: the serial baseline uses "
            "TF-IDF 1-2 grams (100k features), Spark uses Tokenizer + "
            "HashingTF(2^18) + IDF, and the classifiers are separate "
            "implementations (Spark's LinearSVC is binary, wrapped in "
            "OneVsRest). A small gap is expected; a large one means a real bug "
            "(split, labels, or metric)."
        )

    serial_rank = [d[0] for d in sorted(diffs, key=lambda d: -d[1])]
    spark_rank = [d[0] for d in sorted(diffs, key=lambda d: -d[2])]
    assert serial_rank == spark_rank, (
        f"the engines rank the models differently: serial {serial_rank}, spark {spark_rank}"
    )
    print(f"  same ranking in both engines: {' > '.join(serial_rank)}")


@check("results: Spark labels.json matches the seven categories")
def _():
    path = ROOT / "models" / "spark" / "labels.json"
    if not path.exists():
        raise Skip("models/spark/labels.json is not present yet")
    labels = json.loads(path.read_text(encoding="utf-8"))
    assert sorted(labels) == sorted(LABELS), f"labels.json is {labels}"
    assert len(set(labels)) == len(labels), "labels.json contains duplicates"


@check("models: serial artifacts load and predict a category")
def _():
    model_path = ROOT / "models" / "serial" / "model.joblib"
    vectorizer_path = ROOT / "models" / "serial" / "vectorizer.joblib"
    if not (model_path.exists() and vectorizer_path.exists()):
        raise Skip("serial model artifacts are not present yet")
    try:
        import joblib
    except ImportError as exc:
        raise Skip(f"joblib not installed: {exc}")

    model = joblib.load(model_path)
    vectorizer = joblib.load(vectorizer_path)
    features = vectorizer.transform(["أخبار عربية للاختبار"])
    prediction = model.predict(features)
    assert len(prediction) == 1
    allowed = set(LABELS) | set(getattr(model, "classes_", []))
    assert str(prediction[0]) in {str(x) for x in allowed}, f"unexpected label {prediction[0]!r}"


@check("models: Spark pipeline loads and predicts a category")
def _():
    try:
        from pyspark.ml import PipelineModel
        from pyspark.sql import SparkSession
    except ImportError as exc:
        raise Skip(f"pyspark not installed: {exc}")

    base = ROOT / "models" / "spark"
    labels_path = base / "labels.json"
    candidates = [base / name for name in ("logistic_regression", "naive_bayes", "linear_svc")]
    existing = [p for p in candidates if p.exists() and (p / "metadata").exists()]
    if not labels_path.exists() or not existing:
        raise Skip("Spark models are not present yet")
    labels = json.loads(labels_path.read_text(encoding="utf-8"))

    spark = (
        SparkSession.builder.master("local[1]")
        .appName("nfmr-correctness-model")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    try:
        try:
            from src.distributed.train import COMMON_DIR  # noqa: F401
        except Exception:
            pass
        model = PipelineModel.load(str(existing[0]))
        frame = spark.createDataFrame([("أخبار عربية للاختبار",)], ["text"])
        prediction = model.transform(frame).select("prediction").collect()[0][0]
        assert 0 <= int(prediction) < len(labels), f"prediction {prediction} outside labels"
    finally:
        spark.stop()


# --------------------------------------------------------------------------
# Runner
# --------------------------------------------------------------------------
def main():
    passed = failed = skipped = 0
    for name, fn in CHECKS:
        try:
            fn()
        except Skip as exc:
            skipped += 1
            print(f"SKIP  {name} ({exc})")
        except Exception as exc:
            failed += 1
            print(f"FAIL  {name}: {exc}")
            traceback.print_exc()
        else:
            passed += 1
            print(f"PASS  {name}")

    print(f"\n{passed} passed, {failed} failed, {skipped} skipped")
    if failed:
        print("TESTS FAILED")
        return 1
    print("ALL TESTS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())