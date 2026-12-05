"""Compute accuracy AFTER a human provides all 50 original hand labels.

None-of-these examples are excluded from 4-class accuracy as the rubric requires.
"""
from __future__ import annotations

import argparse
import csv
import json
from pathlib import Path
from src.common import human_label


def evaluate(rows: list[dict]) -> tuple[dict, list[dict]]:
    if len(rows) != 50:
        raise ValueError(f"Expected exactly 50 hand-labeled messages; got {len(rows)}")
    correct = 0
    valid = 0
    none_count = 0
    mistakes = []
    for row in rows:
        manual = human_label(row.get("human_label", ""))
        predicted = row.get("predicted_class", "")
        if manual == "None of these":
            none_count += 1
            continue
        valid += 1
        if manual == predicted:
            correct += 1
        else:
            mistakes.append(dict(row, human_label=manual))
    return ({"total_hand_labeled": len(rows), "fit_one_of_four": valid,
             "none_of_these": none_count, "correct_of_four": correct,
             "accuracy_on_applicable_messages": (correct / valid if valid else None),
             "errors_on_applicable_messages": len(mistakes)}, mistakes)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--labels-csv", required=True)
    p.add_argument("--results-json", required=True)
    p.add_argument("--mistakes-csv", required=True)
    args = p.parse_args()
    with open(args.labels_csv, newline="", encoding="utf-8-sig") as f:
        rows = list(csv.DictReader(f))
    metrics, mistakes = evaluate(rows)
    dest = Path(args.results_json)
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_text(json.dumps(metrics, indent=2), encoding="utf-8")
    with open(args.mistakes_csv, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=["message_id", "text", "predicted_class", "predicted_probability", "human_label"])
        writer.writeheader()
        writer.writerows({k: row.get(k, "") for k in writer.fieldnames} for row in mistakes)
    print(json.dumps(metrics, indent=2))


if __name__ == "__main__":
    main()
