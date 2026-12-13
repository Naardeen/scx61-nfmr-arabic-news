
"""Train and evaluate serial Arabic text classification baselines."""

import json
import time
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import f1_score
from sklearn.naive_bayes import MultinomialNB
from sklearn.svm import LinearSVC

from src.common.normalize import normalize
from src.common.split import split_data


DATA_PATH = Path("data/sanad.csv")
OUTPUT_PATH = Path("results/metrics_serial.json")
MODEL_DIR = Path("models/serial")


def evaluate(y_true, y_pred, labels):
    """Return macro F1 and per-class F1."""
    per_class = f1_score(
        y_true, y_pred, labels=labels,
        average=None, zero_division=0
    )

    return {
        "macro_f1": float(
            f1_score(y_true, y_pred, average="macro", zero_division=0)
        ),
        "per_class_f1": {
            str(label): float(score)
            for label, score in zip(labels, per_class)
        },
    }


def main():
    total_start = time.perf_counter()

    print("Loading SANAD dataset...")
    df = pd.read_csv(DATA_PATH)

    print("Splitting data...")
    train, validation, test = split_data(df)

    print(f"Train: {len(train)}")
    print(f"Validation: {len(validation)}")
    print(f"Test: {len(test)}")

    print("\nFitting TF-IDF vectorizer on training data only...")
    vectorizer = TfidfVectorizer(
        preprocessor=normalize,
        ngram_range=(1, 2),
        max_features=100_000,
        min_df=2,
        sublinear_tf=True,
        dtype=np.float32,
    )

    X_train = vectorizer.fit_transform(train["text"])
    X_validation = vectorizer.transform(validation["text"])
    X_test = vectorizer.transform(test["text"])

    y_train = train["label"]
    y_validation = validation["label"]
    y_test = test["label"]
    labels = sorted(df["label"].unique())

    print(f"TF-IDF features: {X_train.shape[1]}")
    print(f"Training matrix: {X_train.shape}")

    models = {
        "logistic_regression": LogisticRegression(
            max_iter=1000,
            random_state=42,
        ),
        "naive_bayes": MultinomialNB(),
        "linear_svc": LinearSVC(
            random_state=42,
            max_iter=2000,
        ),
    }

    results = {}
    best_model = None
    best_model_name = None
    best_validation_f1 = -1.0

    for name, model in models.items():
        print(f"\nTraining {name}...")
        start = time.perf_counter()
        model.fit(X_train, y_train)
        fit_seconds = time.perf_counter() - start

        print("Evaluating training set...")
        train_pred = model.predict(X_train)

        print("Evaluating validation set...")
        validation_pred = model.predict(X_validation)

        print("Evaluating test set...")
        test_pred = model.predict(X_test)

        train_metrics = evaluate(y_train, train_pred, labels)
        validation_metrics = evaluate(
            y_validation, validation_pred, labels
        )
        test_metrics = evaluate(y_test, test_pred, labels)

        results[name] = {
            "macro_f1": test_metrics["macro_f1"],
            "per_class_f1": test_metrics["per_class_f1"],
            "train_macro_f1": train_metrics["macro_f1"],
            "validation_macro_f1": validation_metrics["macro_f1"],
            "test_macro_f1": test_metrics["macro_f1"],
            "overfit_gap": (
                train_metrics["macro_f1"]
                - validation_metrics["macro_f1"]
            ),
            "fit_seconds": round(fit_seconds, 2),
        }

        print(f"Train Macro F1: {train_metrics['macro_f1']:.4f}")
        print(
            f"Validation Macro F1: "
            f"{validation_metrics['macro_f1']:.4f}"
        )
        print(f"Test Macro F1: {test_metrics['macro_f1']:.4f}")
        print(f"Overfit gap: {results[name]['overfit_gap']:.4f}")
        print(f"Fit time: {fit_seconds:.2f} seconds")

        # Select the best model using validation F1 only.
        if validation_metrics["macro_f1"] > best_validation_f1:
            best_validation_f1 = validation_metrics["macro_f1"]
            best_model = model
            best_model_name = name

    # Save the best model and its fitted TF-IDF vectorizer.
    MODEL_DIR.mkdir(parents=True, exist_ok=True)

    model_path = MODEL_DIR / "model.joblib"
    vectorizer_path = MODEL_DIR / "vectorizer.joblib"

    joblib.dump(best_model, model_path)
    joblib.dump(vectorizer, vectorizer_path)

    print(f"\nBest model: {best_model_name}")
    print(f"Best validation Macro F1: {best_validation_f1:.4f}")
    print(f"Model saved to: {model_path}")
    print(f"Vectorizer saved to: {vectorizer_path}")

    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)

    with OUTPUT_PATH.open("w", encoding="utf-8") as f:
        json.dump(results, f, ensure_ascii=False, indent=2)

    print(f"Results saved to: {OUTPUT_PATH}")

    total_seconds = time.perf_counter() - total_start
    print(f"TOTAL TIME: {total_seconds:.2f}s")


if __name__ == "__main__":
    main()
