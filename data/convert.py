
from pathlib import Path
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = ROOT / "data" / "raw"
OUTPUT = ROOT / "data" / "sanad.csv"

records = []
errors = []

categories = {
    "Culture", "Finance", "Medical",
    "Politics", "Religion", "Sports", "Tech"
}

print("Starting SANAD conversion...")

for source_dir in sorted(RAW_DIR.iterdir()):
    if not source_dir.is_dir():
        continue

    for category_dir in sorted(source_dir.iterdir()):
        if not category_dir.is_dir():
            continue

        label = category_dir.name

        if label not in categories:
            continue

        for file_path in category_dir.rglob("*.txt"):
            try:
                text = file_path.read_text(
                    encoding="utf-8"
                ).strip()

                if not text:
                    errors.append(str(file_path))
                    continue

                records.append({
                    "text": text,
                    "label": label
                })

            except (UnicodeDecodeError, OSError) as exc:
                errors.append(f"{file_path}: {exc}")

df = pd.DataFrame(records, columns=["text", "label"])
df.to_csv(OUTPUT, index=False, encoding="utf-8")

print("\nConversion completed!")
print("Total articles:", len(df))
print("Output:", OUTPUT)
print("\nArticles per category:")
print(df["label"].value_counts().sort_index())
print("\nFailed or empty files:", len(errors))

if errors:
    print("First errors:")
    for error in errors[:10]:
        print(error)
