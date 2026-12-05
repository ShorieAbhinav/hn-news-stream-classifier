"""Part 2.1-2.2: train and save an AG News Spark MLlib PipelineModel."""
from __future__ import annotations

import argparse
import csv
import json
from pathlib import Path
from src.common import AG_NEWS_LABELS


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--agnews-train", required=True, help="Path to downloaded 120k-row training Parquet")
    p.add_argument("--model-path", required=True)
    p.add_argument("--class-counts", required=True, help="CSV output path")
    p.add_argument("--metadata-path", help="Optional actual training settings JSON")
    p.add_argument("--max-iter", type=int, default=40)
    p.add_argument("--num-features", type=int, default=65536)
    args = p.parse_args()

    from pyspark.sql import SparkSession, functions as F
    from pyspark.ml import Pipeline
    from pyspark.ml.classification import LogisticRegression
    from pyspark.ml.feature import RegexTokenizer, StopWordsRemover, HashingTF, IDF

    spark = (SparkSession.builder.appName("CS4371-AGNews-training")
             .config("spark.sql.shuffle.partitions", "8").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    data = (spark.read.parquet(args.agnews_train).select("text", "label")
            .dropna().filter(F.length(F.trim(F.col("text"))) > 0)
            .withColumn("label", F.col("label").cast("double")))
    counts = {int(row["label"]): int(row["count"]) for row in data.groupBy("label").count().collect()}
    Path(args.class_counts).parent.mkdir(parents=True, exist_ok=True)
    with open(args.class_counts, "w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["label_id", "class", "article_count"])
        for class_id in sorted(AG_NEWS_LABELS):
            writer.writerow([class_id, AG_NEWS_LABELS[class_id], counts.get(class_id, 0)])
    total = sum(counts.values())
    print("AG News class counts:", {AG_NEWS_LABELS.get(k,k):v for k,v in counts.items()}, "total=", total)
    if total != 120000 or set(counts) != set(AG_NEWS_LABELS):
        raise ValueError(f"Expected complete 120,000-row AG News training set; got {total} and classes {sorted(counts)}")

    pipeline = Pipeline(stages=[
        RegexTokenizer(inputCol="text", outputCol="tokens", pattern=r"\W+", toLowercase=True, minTokenLength=2),
        StopWordsRemover(inputCol="tokens", outputCol="filtered"),
        HashingTF(inputCol="filtered", outputCol="rawFeatures", numFeatures=args.num_features),
        IDF(inputCol="rawFeatures", outputCol="features", minDocFreq=2),
        LogisticRegression(featuresCol="features", labelCol="label", maxIter=args.max_iter,
                           regParam=0.08, family="multinomial"),
    ])
    model = pipeline.fit(data)
    model.write().overwrite().save(args.model_path)
    if args.metadata_path:
        metadata_file = Path(args.metadata_path)
        metadata_file.parent.mkdir(parents=True, exist_ok=True)
        metadata_file.write_text(json.dumps({
            "dataset": "fancyzhx/ag_news", "training_rows": total,
            "class_counts": {AG_NEWS_LABELS.get(k, str(k)): v for k,v in counts.items()},
            "num_features": args.num_features, "max_iter": args.max_iter,
            "min_doc_freq": 2, "reg_param": 0.08, "model_path": args.model_path
        }, indent=2), encoding="utf-8")
    print("Saved fitted PipelineModel to", args.model_path)
    spark.stop()


if __name__ == "__main__":
    main()
