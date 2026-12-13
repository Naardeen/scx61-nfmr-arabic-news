
"""Deterministic data splitting for Serial and Spark baselines."""

import hashlib


def is_test(text: str) -> bool:
    """Return True for the shared 20% test set."""
    return int(hashlib.md5(text.encode("utf-8")).hexdigest(), 16) % 5 == 0


def is_val(text: str) -> bool:
    """Return True for approximately 20% of the non-test data."""
    if is_test(text):
        return False

    salted_text = "validation:" + text
    return (
        int(hashlib.md5(salted_text.encode("utf-8")).hexdigest(), 16) % 5
        == 0
    )


def split_data(df):
    """
    Split data deterministically into train, validation, and test.

    Test: approximately 20% using the shared MD5 rule.
    Validation: approximately 20% of the non-test data.
    Train: all remaining rows.
    """
    required = {"text", "label"}
    if not required.issubset(df.columns):
        raise ValueError("DataFrame must contain 'text' and 'label' columns.")

    if df["text"].isna().any() or df["label"].isna().any():
        raise ValueError("Dataset contains missing text or label values.")

    test_mask = df["text"].apply(is_test)
    val_mask = df["text"].apply(is_val)

    test = df.loc[test_mask].copy()
    validation = df.loc[val_mask].copy()
    train = df.loc[~test_mask & ~val_mask].copy()

    return (
        train.reset_index(drop=True),
        validation.reset_index(drop=True),
        test.reset_index(drop=True),
    )
