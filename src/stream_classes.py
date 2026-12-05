"""Part 2.3(c): second independent Kafka stream -> saved PipelineModel -> per-class running count."""
from __future__ import annotations

import argparse
from src.batch_classify import label_expression


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--bootstrap-servers", default="localhost:9092")
    p.add_argument("--topic", default="topic1")
    p.add_argument("--model-path", required=True)
    p.add_argument("--checkpoint", required=True)
    p.add_argument("--trigger-seconds", type=int, default=30)
    args = p.parse_args()

    from pyspark.ml import PipelineModel
    from pyspark.sql import SparkSession, functions as F
    from pyspark.sql.types import StructType, StructField, StringType

    spark = (SparkSession.builder.appName("CS4371-Part2-Live-Classification")
             .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    schema = StructType([StructField("message_id", StringType()), StructField("text", StringType())])
    kafka = (spark.readStream.format("kafka")
             .option("kafka.bootstrap.servers", args.bootstrap_servers)
             .option("subscribe", args.topic)
             .option("startingOffsets", "earliest").load())
    text = (kafka.select(F.from_json(F.col("value").cast("string"), schema).alias("item"))
            .select("item.*").filter(F.col("text").isNotNull() & (F.length(F.trim("text")) > 0)))
    model = PipelineModel.load(args.model_path)
    predictions = model.transform(text).withColumn("predicted_label", label_expression(F))
    counts = predictions.groupBy("predicted_label").count()
    query = (counts.writeStream.outputMode("complete").format("console")
             .option("truncate", "false")
             .option("checkpointLocation", args.checkpoint)
             .trigger(processingTime=f"{args.trigger_seconds} seconds").start())
    print("Live class counts from SAME fitted model; press Ctrl+C to stop")
    try:
        query.awaitTermination()
    finally:
        query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
