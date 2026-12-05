"""Part 1: Named-entity counting: Kafka topic1 -> Spark -> Kafka topic2.

A 'complete' output snapshot overwrites the entity's Elasticsearch document via
Logstash's document_id, so counts represent cumulative mentions, not sum of repeats.
"""
from __future__ import annotations

import argparse
from src.common import entity_key
from src.ner_udf import named_entities


def args_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--bootstrap-servers", default="localhost:9092")
    p.add_argument("--input-topic", default="topic1")
    p.add_argument("--output-topic", default="topic2")
    p.add_argument("--checkpoint", required=True)
    p.add_argument("--trigger-seconds", type=int, default=30)
    p.add_argument("--spacy-model", default="en_core_web_sm")
    return p


def main() -> None:
    args = args_parser().parse_args()
    import pyspark.sql.functions as F
    import pyspark.sql.types as T
    from pyspark.sql import SparkSession

    spark = (SparkSession.builder.appName("CS4371-Part1-NER")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    schema = T.StructType([
        T.StructField("message_id", T.StringType()),
        T.StructField("text", T.StringType()),
    ])
    incoming = (spark.readStream.format("kafka")
                .option("kafka.bootstrap.servers", args.bootstrap_servers)
                .option("subscribe", args.input_topic)
                .option("startingOffsets", "earliest").load())
    texts = (incoming.select(F.from_json(F.col("value").cast("string"), schema).alias("msg"))
             .select("msg.*").filter(F.col("text").isNotNull()))
    ent_schema = T.ArrayType(T.StructType([
        T.StructField("entity", T.StringType()),
        T.StructField("entity_type", T.StringType()),
    ]))
    # Deliberately execute spaCy on Spark worker Python processes, not on driver.
    # Use an importable module, avoiding `_load_spacy` on the `__main__` daemon.
    # The accompanying launch command ships `src` to Spark Python workers via --py-files.
    entity_udf = F.udf(lambda text: named_entities(text, args.spacy_model), ent_schema)
    mentions = (texts.withColumn("mentions", entity_udf(F.col("text")))
                .select(F.explode("mentions").alias("mention"))
                .select(F.lower(F.regexp_replace(F.trim(F.col("mention.entity")), r"\s+", " ")).alias("entity"),
                        F.col("mention.entity_type").alias("entity_type")))
    counts = mentions.groupBy("entity", "entity_type").count()

    def publish_counts(batch, batch_id: int) -> None:
        if batch.rdd.isEmpty():
            return
        key_udf = F.udf(entity_key, T.StringType())
        data = (batch.withColumn("entity_key", key_udf("entity", "entity_type"))
                .withColumn("batch_id", F.lit(batch_id))
                .withColumn("updated_at", F.date_format(F.current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss'Z'")))
        kafka_rows = data.select(
            F.col("entity_key").cast("string").alias("key"),
            F.to_json(F.struct("entity_key", "entity", "entity_type", "count", "batch_id", "updated_at")).alias("value"))
        (kafka_rows.write.format("kafka")
         .option("kafka.bootstrap.servers", args.bootstrap_servers)
         .option("topic", args.output_topic).save())
        print(f"Entity count batch {batch_id} published to {args.output_topic}")

    query = (counts.writeStream.outputMode("complete")
             .foreachBatch(publish_counts)
             .option("checkpointLocation", args.checkpoint)
             .trigger(processingTime=f"{args.trigger_seconds} seconds").start())
    print("Streaming entity counts; press Ctrl+C to stop")
    try:
        query.awaitTermination()
    finally:
        query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
