from __future__ import annotations

import argparse
import csv
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.common import human_label

parser = argparse.ArgumentParser(description="Join the team member's completed worksheet to the original predictions by message ID.")
parser.add_argument("worksheet", type=Path)
parser.add_argument("--prediction-sample", required=True, type=Path)
parser.add_argument("--output", required=True, type=Path)
args = parser.parse_args()

with args.worksheet.open(encoding="utf-8-sig", newline="") as source:
    labels = list(csv.DictReader(source))
with args.prediction_sample.open(encoding="utf-8-sig", newline="") as source:
    original = list(csv.DictReader(source))
expected = {row["message_id"] for row in original}
submitted = {row.get("message_id", "").strip() for row in labels}
if len(original) != 50 or len(expected) != 50 or len(labels) != 50 or submitted != expected:
    parser.error("The worksheet must contain exactly the 50 original message IDs, once each.")
blank = [row["message_id"] for row in labels if not row.get("human_label", "").strip()]
if blank:
    parser.error(f"{len(blank)} human_label cells are still blank.")
try:
    by_id = {row["message_id"].strip(): human_label(row.get("human_label", "")) for row in labels}
except ValueError as exc:
    parser.error(str(exc))

with args.output.open("x", encoding="utf-8", newline="") as dest:
    writer = csv.DictWriter(dest, fieldnames=list(original[0]))
    writer.writeheader()
    writer.writerows(dict(row, human_label=by_id[row["message_id"]]) for row in original)
