"""Render README figures from the accepted run's evaluation.json.

Reads only the checksum-bound evaluation artifact of the accepted run; it does
not recompute or tune anything. Needs matplotlib (not a runtime dependency):

    python scripts/readme_figures.py
"""
from __future__ import annotations

import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "docs" / "images"


def main() -> None:
    run_id = json.loads((ROOT / "artifacts" / "accepted-run.json").read_text())["run_id"]
    evaluation = ROOT / "artifacts" / "runs" / run_id / "evaluation.json"
    ev = json.loads(evaluation.read_text())["overall"]
    cells = [
        [ev["true_negatives"], ev["false_positives"]],
        [ev["false_negatives"], ev["true_positives"]],
    ]
    fig, ax = plt.subplots(figsize=(5.0, 3.9))
    ax.imshow([[0.55, 0.12], [0.12, 0.55]], cmap="Blues", vmin=0, vmax=1)
    labels = [["true negative", "false positive"], ["false negative", "true positive"]]
    for i in range(2):
        for j in range(2):
            ax.text(j, i, f"{cells[i][j]:,}\n{labels[i][j]}", ha="center", va="center", fontsize=11)
    ax.set_xticks([0, 1], ["not sent to review", "sent to review"])
    ax.set_yticks([0, 1], ["normal\nshipment", "injected\nexception"])
    ax.set_title(f"Held-out evaluation, {ev['shipment_count']:,} shipments\n"
                 f"precision {ev['precision']:.3f}  recall {ev['recall']:.3f}  "
                 f"FPR {ev['false_positive_rate']:.4f}", fontsize=10)
    for spine in ax.spines.values():
        spine.set_visible(False)
    fig.tight_layout()
    OUT.mkdir(parents=True, exist_ok=True)
    fig.savefig(OUT / "confusion_matrix_heldout.png", dpi=150)
    print(f"run {run_id}: TN {cells[0][0]} FP {cells[0][1]} FN {cells[1][0]} TP {cells[1][1]}")


if __name__ == "__main__":
    main()
