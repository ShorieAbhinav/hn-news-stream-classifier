# Hacker News Streaming Classifier

CS4371 Group Project 1, Team 53

Sarah Parratt and Abhinav Shorie

A Kafka, Spark, Elasticsearch and Kibana pipeline that extracts named entities from public Hacker News posts and classifies them with a model trained on AG News.

## Included results

- `outputs/hn_messages.jsonl` contains the original 1,500 real Hacker News records. Batch cleaning retained 1,498 nonempty, distinct texts.
- `outputs/agnews_pipeline_model/` contains the fitted Spark 4.0.1 PipelineModel. Training used the complete 120,000-row AG News split with 30,000 articles per class.
- `outputs/batch/predictions.csv` contains every original cleaned message, prediction and probability. The predicted counts are World 82, Sports 133, Business 193 and Sci/Tech 1,090.
- `outputs/batch/five_examples_per_class.csv` provides five examples per predicted class.
- `outputs/batch/evaluation_50.csv` preserves Abhinav's supplied review. The completed `manual_labels_50.csv` is the evaluator's canonical input. The computed metrics are 38 applicable messages, 12 None of these, 31 correct predictions, 7 errors and 81.5789% accuracy on applicable messages.
- `outputs/figures/` contains original Kibana screenshots, four additional timestamped captures, source measurements and pipeline diagrams.
- `outputs/live_classes.log` and `outputs/stream_class_counts.csv` record the earlier live classification run. `outputs/recording_session/` retains later checkpoint-resumption logs and demonstration records. The original batch results use the original 1,500-record archive.
- `config/kibana_saved_objects.ndjson` contains the saved Lens visualization and data view.

## Environment

Use Python 3.11 or 3.12, Java 17, Docker with Compose, and internet access for the initial dependencies and public data. Run the commands below from this extracted project folder in Bash, WSL, Linux or macOS.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m spacy download en_core_web_sm
export PYTHONPATH="$PWD"
export PYSPARK_PYTHON="$PWD/.venv/bin/python"
export PYSPARK_DRIVER_PYTHON="$PWD/.venv/bin/python"
export SPARK_LOCAL_IP=127.0.0.1
python -m unittest discover -s tests -v
docker compose up -d
```

Kafka is available at `localhost:9092`, Elasticsearch at `localhost:9200`, and Kibana at `localhost:5601`. The Compose configuration binds the services to localhost. Import the saved visualization through Kibana's Saved Objects page.

## Run the two streaming queries

Create the Python source bundle, then start the entity query.

```bash
python -m zipfile -c outputs/runtime_src.zip src
spark-submit --master 'local[1]' --driver-memory 640m \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 \
  --py-files outputs/runtime_src.zip src/stream_entities.py \
  --checkpoint outputs/checkpoints/entities --trigger-seconds 15
```

In a second terminal with the same environment, start classification using the included saved model.

```bash
spark-submit --master 'local[1]' --driver-memory 640m \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 \
  --py-files outputs/runtime_src.zip src/stream_classes.py \
  --model-path outputs/agnews_pipeline_model \
  --checkpoint outputs/checkpoints/classes --trigger-seconds 15
```

In a third terminal, collect public Hacker News records into a new archive and producer cursor.

```bash
python -m src.produce_hn --bootstrap-servers localhost:9092 --topic topic1 \
  --jsonl outputs/new_messages.jsonl --state-file outputs/new_cursor.txt \
  --backfill-items 2500 --max-messages 1500
```

Both Spark consumers read topic1 independently. The entity query publishes running counts to topic2. The classification query prints running predicted-class counts. Checkpoints belong to their respective query, and the provided recorded artifacts retain the original experiment's results.

## Reproduce batch inference and evaluation

```bash
spark-submit --master 'local[1]' --driver-memory 640m src/batch_classify.py \
  --source jsonl --jsonl outputs/hn_messages.jsonl \
  --model-path outputs/agnews_pipeline_model \
  --output-dir outputs/reproduced_batch --min-messages 1000

python -m src.evaluate_manual \
  --labels-csv outputs/batch/manual_labels_50.csv \
  --results-json outputs/batch/manual_accuracy.json \
  --mistakes-csv outputs/batch/manual_mistakes.csv
```

The evaluation counts None of these separately and computes accuracy as correct predictions divided by applicable human-reviewed messages. Disagreements are listed in `outputs/batch/manual_mistakes.csv`.

## Reproduce training

The downloadable AG News training shard's observed SHA-256 is recorded in `outputs/agnews_sha256.txt`.

```bash
python -m src.download_agnews --directory data/agnews
spark-submit --master 'local[1]' --driver-memory 896m src/train_model.py \
  --agnews-train data/agnews --model-path outputs/retrained_agnews_model \
  --class-counts outputs/retrained_agnews_class_counts.csv \
  --metadata-path outputs/retrained_training_metadata.json \
  --num-features 16384 --max-iter 20
```

The main programs accept source, output, model and checkpoint locations as command-line parameters. The public Hacker News source uses no API key.
