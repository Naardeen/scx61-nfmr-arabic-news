"""results.csv -> median per worker count, speedup, efficiency, docs/speedup.png."""
import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

root = Path(__file__).resolve().parents[1]
src = Path(sys.argv[1]) if len(sys.argv) > 1 else root / "benchmarks" / "results.csv"
df = pd.read_csv(src)
med = df.groupby("workers")["time_s"].median().sort_index()
t1 = med.loc[1]
summary = pd.DataFrame({"time_s": med.round(2), "speedup": (t1 / med).round(2)})
summary["efficiency"] = (summary["speedup"] / summary.index).round(2)
summary.to_csv(root / "benchmarks" / "summary.csv")
print("\n| workers | time (s) | speedup | efficiency |\n|---|---|---|---|")
for n, r in summary.iterrows():
    print(f"| {n} | {r.time_s} | {r.speedup} | {r.efficiency} |")

fig, ax = plt.subplots(figsize=(6, 4))
ax.plot(summary.index, summary["speedup"], "o-", label="measured (median of runs)")
ax.plot(summary.index, summary.index, "--", color="gray", label="ideal")
ax.set_xlabel("workers")
ax.set_ylabel("speedup = T(1) / T(N)")
ax.set_xticks(list(summary.index))
ax.legend()
ax.grid(alpha=0.3)
fig.tight_layout()
out = root / "docs" / "speedup.png"
out.parent.mkdir(exist_ok=True)
fig.savefig(out, dpi=150)
print(f"\nsaved {out}")
