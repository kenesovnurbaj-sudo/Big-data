"""Bonus: real-time classification of an unlabeled news stream (Problem 01)
with Spark Structured Streaming, written exactly-once into Iceberg.

Terminal 1:  python -m newslens.stream consume              # runs on the cluster
Terminal 2:  python -m newslens.stream produce --batches 20 # drops CSV files into HDFS

The producer writes each micro-batch to a hidden temp dir and atomically
renames it into the landing directory, so the file source never sees partial files.
"""
from __future__ import annotations

import argparse
import time

from .config import MODEL_METRICS, STREAM_PREDICTIONS, settings
from .utils import banner, log

STREAM_DDL = f"""
CREATE TABLE IF NOT EXISTS {STREAM_PREDICTIONS} (
  article_id STRING, title STRING, predicted_category STRING, confidence DOUBLE,
  true_category STRING, source_file STRING, model_version STRING, processed_at TIMESTAMP)
USING iceberg PARTITIONED BY (days(processed_at))
TBLPROPERTIES ('format-version'='2')
"""


def produce(batches: int, size: int, interval: float) -> None:
    from pyspark.sql import functions as F
    from .ingest import read_raw
    from .spark import get_spark, hadoop_fs
    s = settings()
    spark = get_spark("stream-producer")
    src = read_raw(spark, s.raw_path(1)).filter("split = 'test'").drop("split").cache()
    fs, landing = hadoop_fs(spark, s.stream_landing)
    fs.mkdirs(landing)
    Path = spark._jvm.org.apache.hadoop.fs.Path
    for b in range(batches):
        tmp = f"{s.stream_landing}/_tmp_batch_{b}"
        (src.orderBy(F.rand(seed=b)).limit(size).coalesce(1)
            .write.mode("overwrite").option("quoteAll", "true").option("escape", '"').csv(tmp))
        part = [st.getPath() for st in fs.listStatus(Path(tmp)) if st.getPath().getName().startswith("part-")][0]
        final = Path(f"{s.stream_landing}/news_{int(time.time())}_{b:04d}.csv")
        fs.rename(part, final)
        fs.delete(Path(tmp), True)
        log(f"batch {b + 1}/{batches}: {size} articles -> {final.getName()}")
        time.sleep(interval)
    spark.stop()


def consume(trigger: str, timeout: int | None, max_files: int) -> None:
    from pyspark.sql import functions as F
    from .ingest import RAW_SCHEMA
    from .text import LABELS, clean_col, normalize_col, text_col
    from .spark import get_spark, hadoop_fs
    from .train import load_model, with_readable_output
    s = settings()
    spark = get_spark("stream-consumer")
    fs, landing = hadoop_fs(spark, s.stream_landing)
    fs.mkdirs(landing)
    spark.sql(STREAM_DDL)
    model = load_model(spark)
    from .spark import table_exists
    version = (spark.sql(f"SELECT max(model_version) FROM {MODEL_METRICS}").collect()[0][0]
               if table_exists(spark, MODEL_METRICS) else None) or "latest"
    labels = F.array(*[F.lit(x) for x in LABELS])

    raw = (spark.readStream.schema(RAW_SCHEMA).option("header", "false").option("escape", '"')
           .option("maxFilesPerTrigger", max_files).csv(s.stream_landing))
    prepared = (raw.select(clean_col(F.col("title")).alias("title"),
                           clean_col(F.col("description")).alias("description"),
                           F.element_at(labels, F.col("class_index")).alias("true_category"),
                           F.input_file_name().alias("source_file"))
                .withColumn("text", text_col(F.col("title"), F.col("description")))
                .withColumn("text_clean", normalize_col(F.col("text")))
                .withColumn("article_id", F.substring(F.sha2(F.concat_ws("||", F.lower("title"),
                                                                         F.lower("description")), 256), 1, 16)))
    scored = (with_readable_output(model.transform(prepared))
              .select("article_id", "title", "predicted_category",
                      F.col("confidence").cast("double").alias("confidence"), "true_category",
                      "source_file", F.lit(version).alias("model_version"),
                      F.current_timestamp().alias("processed_at")))

    banner(f"Streaming: {s.stream_landing} -> {STREAM_PREDICTIONS} (trigger {trigger})")
    sink = (scored.writeStream.format("iceberg").outputMode("append")
            .trigger(processingTime=trigger)
            .option("checkpointLocation", s.stream_checkpoint)
            .toTable(STREAM_PREDICTIONS))
    live = (scored.groupBy("predicted_category").count().writeStream
            .outputMode("complete").format("console").option("truncate", "false")
            .trigger(processingTime=trigger).start())
    try:
        sink.awaitTermination(timeout)
    finally:
        for q in (sink, live):
            if q.isActive:
                q.stop()
        acc = spark.sql(f"SELECT avg(CAST(predicted_category = true_category AS INT)) AS acc, count(*) AS n "
                        f"FROM {STREAM_PREDICTIONS}").collect()[0]
        log(f"stream table rows: {acc['n']}, online accuracy: {acc['acc']}")
        spark.stop()


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("produce")
    p.add_argument("--batches", type=int, default=20)
    p.add_argument("--size", type=int, default=50)
    p.add_argument("--interval", type=float, default=3.0)
    c = sub.add_parser("consume")
    c.add_argument("--trigger", default="5 seconds")
    c.add_argument("--timeout", type=int, default=None, help="stop after N seconds")
    c.add_argument("--max-files", type=int, default=2)
    args = ap.parse_args(argv)
    if args.cmd == "produce":
        produce(args.batches, args.size, args.interval)
    else:
        consume(args.trigger, args.timeout, args.max_files)


if __name__ == "__main__":
    main()
