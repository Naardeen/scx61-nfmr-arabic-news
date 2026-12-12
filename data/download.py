"""Download SANAD and create a small balanced sample."""

from pathlib import Path
from datasets import load_dataset

ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = ROOT / "data"
SAMPLE_DIR = DATA_DIR / "sample"

DATA_DIR.mkdir(parents=True, exist_ok=True)
SAMPLE_DIR.mkdir(parents=True, exist_ok=True)

print("Loading SANAD dataset...")
dataset = load_dataset("Mouwiya/SANAD", split="train")

df = dataset.to_pandas()

required_columns = {"text", "label"}
if not required_columns.issubset(df.columns):
    raise ValueError(f"Dataset must contain {required_columns}; found {list(df.columns)}")

df = df[["text", "label"]].dropna()

full_path = DATA_DIR / "sanad.csv"
df.to_csv(full_path, index=False, encoding="utf-8")

sample = df.groupby("label").sample(
    n=min(100, int(df["label"].value_counts().min())),
    random_state=42
)
sample_path = SAMPLE_DIR / "sample.csv"
sample.to_csv(sample_path, index=False, encoding="utf-8")

print(f"Full dataset: {len(df)} rows -> {full_path}")
print(f"Sample: {len(sample)} rows -> {sample_path}")
print("\nRows per label:")
print(df["label"].value_counts())
