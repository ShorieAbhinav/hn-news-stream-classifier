"""Part 2.1 and 2.3(a-b): classify original topic1 messages, export CSV,
make 50-message RANDOM human-labeling worksheet and five examples per class.

Use --source jsonl OR --source kafka; the JSONL file is the producer's archive.
"""
from __future__ import annotations

import argparse
import csv
from pathlib import Path

from src.common import AG_NEWS_LABELS


def label_expression(F):
    label = F.col("prediction").cast("int")
    expression = F.when(label == 0, F.lit(AG_NEWS_LABELS[0]))
    for idx, name in list(AG_NEWS_LABELS.items())[1:]:
        expression = expression.when(label == idx, F.lit(name))
    return expression.otherwise(F.lit("INVALID"))


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--source", choices=["jsonl", "kafka"], default="jsonl")
    p.add_argument("--jsonl", help="Producer archive; required for source=jsonl")
    p.add_argument("--bootstrap-servers", default="localhost:9092")
    p.add_argument("--input-topic", default="topic1")
    p.add_argument("--model-path", required=True)
    p.add_argument("--output-dir", required=True)
    p.add_argument("--min-messages", type=int, default=1000)
    p.add_argument("--sample-seed", type=int, default=4371)
    args = p.parse_args()
    if args.source == "jsonl" and not args.jsonl:
        p.error("--jsonl is required when --source jsonl")

    from pyspark.ml import PipelineModel
    from pyspark.ml.functions import vector_to_array
    from pyspark.sql import SparkSession, functions as F
    from pyspark.sql.types import StructType, StructField, StringType
    from pyspark.sql.window import Window

    spark = (SparkSession.builder.appName("CS4371-Part2-Batch")
             .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    if args.source == "jsonl":
        raw = spark.read.json(args.jsonl)
    else:
        record_schema = StructType([
            StructField("message_id", StringType()), StructField("text", StringType())])
        kafka_raw = (spark.read.format("kafka")
                     .option("kafka.bootstrap.servers", args.bootstrap_servers)
                     .option("subscribe", args.input_topic)
                     .option("startingOffsets", "earliest")
                     .option("endingOffsets", "latest").load())
        raw = (kafka_raw.select(F.from_json(F.col("value").cast("string"), record_schema).alias("msg"))
               .select("msg.*"))
    rows_in = raw.count()
    clean = (raw.select(F.col("message_id").cast("string"), F.col("text").cast("string"))
             .filter(F.col("text").isNotNull() & (F.length(F.trim(F.col("text"))) > 0))
             .dropDuplicates(["text"]))
    rows_out = clean.count()
    print(f"Raw messages: {rows_in}; nonempty distinct-text messages: {rows_out}")
    if rows_out < args.min_messages:
        raise ValueError(f"Need at least {args.min_messages} real, nonempty unique messages; got {rows_out}. Keep producer running.")

    model = PipelineModel.load(args.model_path)
    predicted = model.transform(clean)
    predicted = (predicted
                 .withColumn("predicted_label", label_expression(F))
                 .withColumn("probability_of_prediction",
                             F.element_at(vector_to_array(F.col("probability")),
                                          F.col("prediction").cast("int") + F.lit(1)))
                 .select("message_id", "text", "prediction", "predicted_label", "probability_of_prediction")
                 .cache())
    out = Path(args.output_dir)
    out.mkdir(parents=True, exist_ok=True)

    def write_csv(filename: str, headings: list[str], records) -> None:
        with (out / filename).open("w", encoding="utf-8", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(headings)
            for record in records:
                writer.writerow(record)

    all_predictions = predicted.orderBy("message_id").toLocalIterator()
    write_csv("predictions.csv",
              ["message_id", "text", "prediction_id", "predicted_class", "predicted_probability"],
              ([r["message_id"], r["text"], int(r["prediction"]), r["predicted_label"],
                round(float(r["probability_of_prediction"]), 6)] for r in all_predictions))

    class_counts = {r["predicted_label"]: r["count"] for r in predicted.groupBy("predicted_label").count().collect()}
    write_csv("predicted_class_counts.csv", ["class", "messages"],
              ([name, class_counts.get(name, 0)] for name in AG_NEWS_LABELS.values()))
    examples_window = Window.partitionBy("predicted_label").orderBy(F.rand(args.sample_seed))
    examples = (predicted.withColumn("row_number", F.row_number().over(examples_window))
                .filter(F.col("row_number") <= 5).orderBy("predicted_label", "row_number").collect())
    write_csv("five_examples_per_class.csv",
              ["predicted_class", "message_id", "text", "predicted_probability"],
              ([r["predicted_label"], r["message_id"], r["text"],
                round(float(r["probability_of_prediction"]), 6)] for r in examples))
    samples = predicted.orderBy(F.rand(args.sample_seed)).limit(50).collect()
    write_csv("manual_labels_50.csv",
              ["message_id", "text", "predicted_class", "predicted_probability", "human_label"],
              ([r["message_id"], r["text"], r["predicted_label"],
                round(float(r["probability_of_prediction"]), 6), ""] for r in samples))
    with (out / "collection_summary.txt").open("w", encoding="utf-8") as f:
        f.write(f"Source: {args.source}\nRaw count: {rows_in}\nClean distinct-text count: {rows_out}\n")
        f.write("Labels: " + ", ".join(f"{label}={class_counts.get(label,0)}" for label in AG_NEWS_LABELS.values()) + "\n")
    print("Saved batch outputs to", out)
    print("Next: a team member must personally label the blank 'human_label' cells in manual_labels_50.csv before evaluation.")
    predicted.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
