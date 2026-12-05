#!/usr/bin/env bash
set -euo pipefail
worksheet=${1:?Usage: bash scripts/finish_after_labels.sh COMPLETED_WORKSHEET.csv}
worksheet="$(realpath "$worksheet")"
cd "$(dirname "$0")/.."
if [[ -f .venv/bin/activate ]]; then source .venv/bin/activate; fi
export PYTHONPATH="$PWD"
batch=outputs/batch
python3 scripts/import_manual_labels.py "$worksheet" \
 --prediction-sample "$batch/manual_labels_50.csv" \
 --output "$batch/manual_labels_final_50.csv"
python3 -m src.evaluate_manual \
 --labels-csv "$batch/manual_labels_final_50.csv" \
 --results-json "$batch/manual_accuracy.json" --mistakes-csv "$batch/manual_mistakes.csv"
python3 scripts/build_report.py --root . --output report_with_evaluation.pdf \
 --netid "${NETID:-[NETID]}" --team-number "${TEAM_NUMBER:-53}" \
 --partner-name "${PARTNER_NAME:-[PARTNER NAME NEEDED]}" \
 --partner-netid "${PARTNER_NETID:-[PARTNER NETID NEEDED]}" \
 --partner-contribution "${PARTNER_CONTRIBUTION:-Partner to confirm work completed before submission.}" \
 --video-link "${VIDEO_LINK:-[NARRATED VIDEO LINK NEEDED]}"
