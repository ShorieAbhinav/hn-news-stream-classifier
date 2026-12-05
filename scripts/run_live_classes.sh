#!/usr/bin/env bash
# Real Part 2 class-count streaming process. Run after src/train_model.py succeeds.
set -euo pipefail
cd "$(dirname "$0")/.."
source .venv/bin/activate
export JAVA_HOME="$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")"
export SPARK_LOCAL_IP=127.0.0.1
export PYTHONPATH="$PWD"
export PYSPARK_PYTHON="$PWD/.venv/bin/python"
export PYSPARK_DRIVER_PYTHON="$PWD/.venv/bin/python"
if [[ ! -d outputs/agnews_pipeline_model/metadata ]]; then
  echo 'ERROR: Train and save the AG News model first using bash scripts/run_part2.sh.' >&2
  exit 2
fi
if [[ ! -f outputs/spark_class_src.zip ]]; then python -m zipfile -c outputs/spark_class_src.zip src; fi
spark-submit --master "${SPARK_MASTER:-local[1]}" --driver-memory "${LIVE_DRIVER_MEMORY:-640m}" \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 \
  --py-files outputs/spark_class_src.zip \
  src/stream_classes.py \
  --bootstrap-servers localhost:9092 \
  --topic topic1 --model-path outputs/agnews_pipeline_model \
  --checkpoint outputs/checkpoints/classes --trigger-seconds 30
