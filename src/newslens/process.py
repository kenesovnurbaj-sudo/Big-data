"""Stage 03-04: distributed cleaning / transformation with Spark DataFrames and
storage in the Iceberg lakehouse.

    python -m newslens.process                  # base corpus -> lake.news.articles
    python -m newslens.process --scale 10       # x10 corpus  -> lake.news.articles_x10

Steps (all executed as parallel tasks on the executors):
  1. schema-driven read of the HDFS raw zone (split discovered from directory)
  2. data-quality filter (invalid labels, nulls, too-short texts)
  3. HTML/entity cleaning + normalisation (shared rules in newslens.text)
  4. wire-service source extraction (regex)
  5. content-hash article_id + deduplication within each split
  6. leakage guard: anti-join removes train rows that also occur in test
  7. broadcast join with the categories dimension table
  8. write to Iceberg (overwrite of split=train/test only -> new snapshot)
  9. gold aggregates: per-category statistics + top sources
"""
from __future__ import annotations

import argparse

from .config import ARTICLES, CATEGORIES, CATEGORY_STATS, settings
from .text import CATEGORY_DESCRIPTIONS, LABELS, clean_col, normalize_col, source_col, text_col
from .utils import Timer, banner, log, new_run_id, record_run, write_json

ARTICLES_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
  article_id   STRING    COMMENT 'sha256(title||description)[0:16]',
  split        STRING    COMMENT 'train | test | incoming',
  class_index  INT,
  label        INT       COMMENT 'class_index - 1 (MLlib label)',
  category     STRING,
  title        STRING,
  description  STRING,
  text         STRING    COMMENT 'cleaned readable text: title. description',
  text_clean   STRING    COMMENT 'lower-case alphanumeric tokens (TF-IDF input)',
  n_tokens     INT,
  source       STRING    COMMENT 'wire service, e.g. Reuters / AP / AFP',
  batch_id     STRING,
  ingest_ts    TIMESTAMP)
USING iceberg
PARTITIONED BY (split, category)
TBLPROPERTIES (
  'format-version'='2',
  'write.distribution-mode'='hash',
  'write.parquet.compression-codec'='zstd',
  'history.expire.max-snapshot-age-ms'='2592000000')
"""


def table_for_scale(scale: int) -> str:
    return ARTICLES if scale == 1 else f"{ARTICLES}_x{scale}"


def ensure_categories(spark):
    rows = [(i + 1, i, name, CATEGORY_DESCRIPTIONS[name]) for i, name in enumerate(LABELS)]
    df = spark.createDataFrame(rows, "class_index INT, label INT, category STRING, category_description STRING")
    df.writeTo(CATEGORIES).using("iceberg").tableProperty("format-version", "2").createOrReplace()
    return spark.table(CATEGORIES)


def transform(spark, raw, cats, batch_id: str):
    """Pure DataFrame transformation (no actions) — reused by the benchmark."""
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    valid = raw.filter(F.col("class_index").between(1, 4)
                       & F.col("title").isNotNull() & F.col("description").isNotNull())
    df = (valid
          .select("class_index", "split",
                  clean_col(F.col("title")).alias("title"),
                  clean_col(F.col("description")).alias("description"),
                  source_col(F.col("title"), F.col("description")).alias("source"))
          .withColumn("text", text_col(F.col("title"), F.col("description")))
          .withColumn("text_clean", normalize_col(F.col("text")))
          .withColumn("n_tokens", F.size(F.split("text_clean", " ")).cast("int"))
          .filter(F.col("n_tokens") >= 3)
          .withColumn("article_id", F.substring(
              F.sha2(F.concat_ws("||", F.lower("title"), F.lower("description")), 256), 1, 16)))

    # deterministic dedup: identical content keeps the row with the smallest label
    w = Window.partitionBy("split", "article_id").orderBy("class_index", "source")
    deduped = df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
    test_ids = deduped.filter(F.col("split") == "test").select("article_id")
    train = deduped.filter(F.col("split") == "train").join(test_ids, "article_id", "left_anti")
    other = deduped.filter(F.col("split") != "train")
    clean = train.unionByName(other)

    joined = (clean.join(F.broadcast(cats.select("class_index", "label", "category")), "class_index")
              .withColumn("batch_id", F.lit(batch_id))
              .withColumn("ingest_ts", F.current_timestamp()))
    return joined.select("article_id", "split", "class_index", "label", "category", "title",
                         "description", "text", "text_clean", "n_tokens", "source",
                         "batch_id", "ingest_ts"), {"valid": valid, "df": df, "deduped": deduped}


def write_articles(spark, df, table: str) -> None:
    from pyspark.sql import functions as F
    spark.sql(ARTICLES_DDL.format(table=table))
    # Columns added later by schema evolution (e.g. reading_time_sec) are
    # written as NULL so the job keeps working against the evolved schema.
    target = spark.table(table).schema
    for f in target:
        if f.name not in df.columns:
            df = df.withColumn(f.name, F.lit(None).cast(f.dataType))
    df = df.select([f.name for f in target])
    # Static overwrite of the train/test partitions only (metadata-level delete +
    # append in ONE atomic commit). The 'incoming' partition written by the
    # lakehouse demo / streaming job is left untouched.
    df.writeTo(table).overwrite(F.col("split").isin("train", "test"))


def gold_aggregates(spark, table: str) -> dict:
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window
    art = spark.table(table)
    stats = (art.groupBy("split", "category")
             .agg(F.count("*").alias("articles"),
                  F.round(F.avg("n_tokens"), 2).alias("avg_tokens"),
                  F.expr("percentile_approx(n_tokens, 0.5)").alias("median_tokens"),
                  F.countDistinct("source").alias("distinct_sources"))
             .orderBy("split", "category"))
    stats.writeTo(CATEGORY_STATS).using("iceberg").createOrReplace()
    top_sources = (art.filter(F.col("source") != "unknown")
                   .groupBy("category", "source").count()
                   .withColumn("rank", F.row_number().over(
                       Window.partitionBy("category").orderBy(F.desc("count"))))
                   .filter("rank <= 5").orderBy("category", "rank"))
    print("\n  Gold table lake.news.category_stats")
    stats.show(20, truncate=False)
    print("  Top-5 wire services per category")
    top_sources.show(20, truncate=False)
    return {"category_stats": [r.asDict() for r in stats.collect()],
            "top_sources": [r.asDict() for r in top_sources.collect()]}


def run(spark, scale: int = 1, collect_stats: bool = True) -> dict:
    from pyspark.sql import functions as F
    from .ingest import read_raw
    from .spark import current_snapshot, target_partitions

    s = settings()
    table = table_for_scale(scale)
    t = Timer()
    batch_id = new_run_id("batch")
    cats = ensure_categories(spark)
    raw = read_raw(spark, s.raw_path(scale))
    n_in = raw.rdd.getNumPartitions()
    parts = target_partitions(spark)
    if n_in < parts:          # 30 MB CSV = 1 split: spread it over all cores first
        raw = raw.repartition(parts)
    log(f"input {s.raw_path(scale)}: {n_in} file splits -> {raw.rdd.getNumPartitions()} partitions")
    out, stages = transform(spark, raw, cats, batch_id)

    quality = {}
    if collect_stats:
        with t("quality_counts"):
            quality = {
                "raw_rows": raw.count(),
                "valid_rows": stages["valid"].count(),
                "after_length_filter": stages["df"].count(),
                "after_dedup": stages["deduped"].count(),
            }
    with t("transform_and_write"):
        write_articles(spark, out, table)
    snap = current_snapshot(spark, table)
    written = spark.table(table).filter(F.col("split").isin("train", "test"))
    per_split = {r["split"]: r["count"] for r in written.groupBy("split").count().collect()}
    if collect_stats:
        quality["written"] = per_split
        quality["rejected_invalid"] = quality["raw_rows"] - quality["valid_rows"]
        quality["rejected_too_short"] = quality["valid_rows"] - quality["after_length_filter"]
        quality["duplicates_removed"] = quality["after_length_filter"] - quality["after_dedup"]
        quality["leakage_removed"] = quality["after_dedup"] - sum(per_split.values())
        log(f"data quality: {quality}")
    rows = sum(per_split.values())
    record_run(spark, "process", seconds=t.seconds["transform_and_write"], rows=rows,
               snapshot_id=snap, scale=scale, details={"table": table, "batch_id": batch_id, **quality})
    return {"table": table, "snapshot_id": snap, "rows": rows, "quality": quality, "timings": t.seconds}


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--scale", type=int, default=1)
    ap.add_argument("--no-stats", action="store_true")
    args = ap.parse_args(argv)
    from .spark import get_spark
    spark = get_spark(f"process-x{args.scale}")
    banner(f"03. Spark processing -> 04. Iceberg ({table_for_scale(args.scale)})")
    report = run(spark, args.scale, collect_stats=not args.no_stats)
    if args.scale == 1:
        report["gold"] = gold_aggregates(spark, ARTICLES)
        spark.sql(f"SELECT * FROM {ARTICLES} WHERE split='train' LIMIT 5") \
            .select("article_id", "category", "source", "n_tokens", "text").show(5, truncate=80)
    log(f"report -> {write_json(f'process_report_x{args.scale}.json', report)}")
    spark.stop()


if __name__ == "__main__":
    main()
