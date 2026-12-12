"""Deterministic data splitting for Serial and Spark baselines."""

import hashlib


def is_test(text: str) -> bool:
    """Return True for the shared 20% test set used by Spark and Serial."""
    return int(hashlib.md5(text.encode("utf-8")).hexdigest(), 16) % 5 == 0


def split_data(df):
    from sklearn.model_selection import train_test_split
    """
    Split a dataframe into train, validation, and test.

    Test: shared deterministic 20% split.
    Validation: 20% of the remaining data, stratified by label.
    Train: the remaining 80%.
    """
    required = {"text", "label"}
    if not required.issubset(df.columns):
        raise ValueError("DataFrame must contain 'text' and 'label' columns.")

    if df["text"].isna().any() or df["label"].isna().any():
        raise ValueError("Dataset contains missing text or label values.")

    test_mask = df["text"].apply(is_test)

    test = df.loc[test_mask].copy()
    remaining = df.loc[~test_mask].copy()

    train, validation = train_test_split(
        remaining,
        test_size=0.20,
        random_state=42,
        stratify=remaining["label"],
    )

    return (
        train.reset_index(drop=True),
        validation.reset_index(drop=True),
        test.reset_index(drop=True),
    )
