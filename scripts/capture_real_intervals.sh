#!/usr/bin/env bash
# Produces TRUE elapsed-time snapshots from Sarah's live Elasticsearch index.
# These are supporting ES plots, not screenshots of the Kibana interface.
set -euo pipefail
cd "$(dirname "$0")/.."
source .venv/bin/activate
export PYTHONPATH="$PWD"
minutes="${1:-5}"
echo "You will get four real Elasticsearch snapshots after ${minutes}, $((minutes*2)), $((minutes*3)), $((minutes*4)) minutes."
echo "Keep the Kafka -> Spark -> Logstash -> Elasticsearch pipeline and HN producer running with fresh data."
python -m src.snapshot_entities --elasticsearch-url http://localhost:9200 \
  --index cs4371-entities --output-dir outputs/figures \
  --interval-minutes "$minutes" --snapshots 4
