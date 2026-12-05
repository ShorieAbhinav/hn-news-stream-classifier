#!/usr/bin/env bash
# Executes real AG News download/training and batch prediction on LOCAL Sarah WSL dataset.
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ ! -f outputs/hn_messages.jsonl ]]; then
  echo "MISSING: outputs/hn_messages.jsonl on this computer. Do not replace your real 1500-message archive with a fixture." >&2
  exit 2
fi
source .venv/bin/activate
export JAVA_HOME="$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")"
export SPARK_LOCAL_IP=127.0.0.1
export PYTHONPATH="$PWD"
export PYSPARK_PYTHON="$PWD/.venv/bin/python"
export PYSPARK_DRIVER_PYTHON="$PWD/.venv/bin/python"
mkdir -p outputs/batch data/agnews outputs
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
printf 'Existing real message lines: '; wc -l < outputs/hn_messages.jsonl
if ! compgen -G 'data/agnews/train-*.parquet' >/dev/null; then
  echo 'Downloading AG News Parquet training data...'
  python -m src.download_agnews --directory data/agnews
fi
if [[ ! -d outputs/agnews_pipeline_model/metadata ]]; then
  echo 'Training Spark MLlib pipeline on AG News...'
  spark-submit --master "${SPARK_MASTER:-local[1]}" --driver-memory "${TRAIN_DRIVER_MEMORY:-896m}" --conf spark.ui.enabled=false src/train_model.py \
    --agnews-train data/agnews \
    --model-path outputs/agnews_pipeline_model \
    --class-counts outputs/agnews_class_counts.csv \
    --metadata-path outputs/training_metadata.json \
    --max-iter "${MAX_ITER:-20}" --num-features "${NUM_FEATURES:-16384}"
else
  echo 'Existing fitted model found, leaving it unchanged.'
fi
if [[ -e outputs/batch/predictions.csv || -e outputs/batch/manual_labels_50.csv ]]; then
  echo 'Existing batch evidence found. To make another run, provide a new --output-dir to src/batch_classify.py.'
  exit 0
fi
printf '\nRunning REAL batch inference on Sarah\x27s collected messages...\n'
spark-submit --master "${SPARK_MASTER:-local[1]}" --driver-memory "${BATCH_DRIVER_MEMORY:-640m}" --conf spark.ui.enabled=false src/batch_classify.py \
  --source jsonl --jsonl outputs/hn_messages.jsonl \
  --model-path outputs/agnews_pipeline_model \
  --output-dir outputs/batch --min-messages 1000
printf '\nGenerated predictions.csv, predicted_class_counts.csv, five_examples_per_class.csv and manual_labels_50.csv.\n'
printf 'NEXT: Sarah personally fills 50 human_label cells, then run scripts/finish_after_labels.sh.\n'
