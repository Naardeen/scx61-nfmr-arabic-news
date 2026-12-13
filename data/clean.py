
import pandas as pd

INPUT = "data/sanad_original.csv"
OUTPUT = "data/sanad.csv"

df = pd.read_csv(INPUT)

before = len(df)

# Remove rows with missing or empty text
df = df.dropna(subset=["text", "label"])
df["text"] = df["text"].astype(str).str.strip()
df = df[df["text"] != ""]

# Remove texts that have conflicting labels
conflicts = df.groupby("text")["label"].nunique()
conflict_texts = conflicts[conflicts > 1].index

df = df[~df["text"].isin(conflict_texts)]

# Remove exact duplicate texts
df = df.drop_duplicates(subset=["text"], keep="first")

df = df.reset_index(drop=True)
df.to_csv(OUTPUT, index=False, encoding="utf-8")

print("Original rows:", before)
print("Conflicting texts removed:", len(conflict_texts))
print("Final rows:", len(df))
print("\nArticles per category:")
print(df["label"].value_counts())
print("\nColumns:", df.columns.tolist())

