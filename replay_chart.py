"""Render counters and latency from the verified double-delivery run."""

import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt


ROOT = Path(__file__).resolve().parent / "reports"
record = json.loads((ROOT / "replay-verification.json").read_text(encoding="utf-8-sig"))
fig, axes = plt.subplots(1, 2, figsize=(10.5, 4.8))
for x, phase in enumerate(record[key] for key in ("first", "second")):
    axes[0].bar(x - .18, phase["received"], .36, color="#718d96", label="Spark deliveries" if x == 0 else None)
    axes[0].bar(x + .18, phase["database_rows"], .36, color="#166a56", label="Unique SQL rows" if x == 0 else None)
    axes[1].bar(x, phase["p95_seconds"], .62, color="#166a56")
for ax in axes:
    ax.set(xticks=[0, 1], xticklabels=["First load", "After repeated deliveries"])
axes[0].set(title="Duplicate replay and idempotent merge", ylabel="Rows")
axes[0].legend()
axes[1].set(title="Broker-to-Spark delivery delay", ylabel="95th percentile (seconds)")
fig.text(.02, .015, "Local replay of USDA SCAN data · delay includes launch and micro-batch overhead.", fontsize=8)
fig.tight_layout(rect=(0, .04, 1, .97))
(ROOT / "figures").mkdir(exist_ok=True)
fig.savefig(ROOT / "figures" / "replay-health.png", dpi=165, facecolor="#f9fbf9")
