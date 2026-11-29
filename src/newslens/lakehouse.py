"""Stage 04 (part 2): Apache Iceberg data-management features, demonstrated on
the real lake.news.articles table. Every step prints evidence for the defense
and the summary is saved to results/lakehouse_demo.json.

    python -m newslens.lakehouse            # full demo (idempotent, safe to re-run)
    python -m newslens.lakehouse --compact  # + compaction (rewrite_data_files)

Features shown
  1. Snapshots & history (metadata tables)
  2. Idempotent incremental ingestion with MERGE INTO (ACID upsert)
  3. Time travel (VERSION AS OF snapshot id / TIMESTAMP AS OF)
  4. Schema evolution (ADD COLUMN + back-fill; old snapshots keep old schema)
  5. Partition evolution (ADD PARTITION FIELD days(ingest_ts), no data rewrite)
  6. Safety net: accidental DELETE -> rollback_to_snapshot
  7. Physical layout: .files / .partitions / .manifests on HDFS
  8. (optional) Compaction with rewrite_data_files
"""
from __future__ import annotations

import argparse
import time

from .config import ARTICLES, CATALOG, NAMESPACE
from .utils import banner, log, new_run_id, record_run, write_json

T = ARTICLES
T_REL = f"{NAMESPACE}.articles"   # identifier relative to the catalog, for CALL procedures


def count(spark, sql_from: str = T) -> int:
    return spark.sql(f"SELECT count(*) FROM {sql_from}").collect()[0][0]


def show_snapshots(spark, n: int = 10):
    spark.sql(f"""
        SELECT committed_at, snapshot_id, parent_id, operation,
               summary['added-records']   AS added,
               summary['deleted-records'] AS deleted,
               summary['total-records']   AS total
        FROM {T}.snapshots ORDER BY committed_at DESC LIMIT {n}""").show(n, truncate=False)


def incoming_batch(spark, n_new: int = 300, n_redelivered: int = 100):
    """Simulate a new delivery from the news feed: some genuinely new articles
    (perturbed copies => new content hash) and some re-sent duplicates."""
    from pyspark.sql import functions as F
    from .text import normalize_col
    base = spark.table(T).filter("split = 'test'")
    redelivered = base.orderBy(F.xxhash64("article_id")).limit(n_redelivered)
    fresh = (base.orderBy(F.xxhash64("article_id", F.lit("fresh"))).limit(n_new)
             .withColumn("description", F.expr(
                 "array_join(filter(split(description, ' '), (w, i) -> pmod(hash(w, i, 'incoming'), 7) <> 0), ' ')"))
             .withColumn("text", F.concat_ws(". ", "title", "description"))
             .withColumn("text_clean", normalize_col(F.col("text")))
             .withColumn("n_tokens", F.size(F.split("text_clean", " ")).cast("int"))
             .withColumn("article_id", F.substring(
                 F.sha2(F.concat_ws("||", F.lower("title"), F.lower("description")), 256), 1, 16))
             .withColumn("split", F.lit("incoming")))
    batch = new_run_id("incoming")
    cols = spark.table(T).columns
    return (redelivered.unionByName(fresh.select(redelivered.columns))
            .withColumn("batch_id", F.lit(batch))
            .withColumn("ingest_ts", F.current_timestamp())
            .select(cols)), batch


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--compact", action="store_true", help="also run rewrite_data_files")
    args = ap.parse_args(argv)

    from pyspark.sql import functions as F
    from .spark import current_snapshot, get_spark, read_snapshot, table_exists
    spark = get_spark("lakehouse-demo")
    if not table_exists(spark, T):
        raise SystemExit(f"{T} does not exist — run `make process` first")
    t_start = time.perf_counter()
    out = {}

    # ------------------------------------------------------------------ 1
    banner("1. Snapshots & history — every commit is an immutable snapshot")
    show_snapshots(spark)
    s0 = current_snapshot(spark, T)
    out["snapshot_before"] = s0
    out["rows_before"] = count(spark)
    log(f"current snapshot {s0}, rows {out['rows_before']}")
    time.sleep(1.1)  # make TIMESTAMP AS OF strictly separate snapshots
    ts_before = spark.sql("SELECT current_timestamp()").collect()[0][0]

    # ------------------------------------------------------------------ 2
    banner("2. MERGE INTO — idempotent, ACID upsert of an incoming batch")
    inc, batch = incoming_batch(spark)
    inc.cache()
    n_inc = inc.count()
    inc.createOrReplaceTempView("incoming_batch")
    spark.sql(f"""
        MERGE INTO {T} t
        USING incoming_batch s
        ON t.article_id = s.article_id
        WHEN MATCHED THEN UPDATE SET t.batch_id = s.batch_id, t.ingest_ts = s.ingest_ts
        WHEN NOT MATCHED THEN INSERT *""")
    s1 = current_snapshot(spark, T)
    after_merge = count(spark)
    inserted = after_merge - out["rows_before"]
    updated = spark.sql(f"SELECT count(*) FROM {T} WHERE batch_id = '{batch}' AND split <> 'incoming'").collect()[0][0]
    log(f"incoming rows {n_inc}: inserted {inserted}, matched/updated {updated} (no duplicates created)")
    spark.sql(f"SELECT split, count(*) AS n FROM {T} GROUP BY split ORDER BY split").show()
    out.update(snapshot_after_merge=s1, incoming_rows=n_inc, inserted=inserted, updated=updated)

    # ------------------------------------------------------------------ 3
    banner("3. Time travel — query the table as it was before the MERGE")
    v_old = count(spark, f"{T} VERSION AS OF {s0}")
    ts_old = count(spark, f"{T} TIMESTAMP AS OF '{ts_before}'")
    log(f"VERSION AS OF {s0}: {v_old} rows | TIMESTAMP AS OF '{ts_before}': {ts_old} rows | "
        f"current: {after_merge} rows")
    spark.sql(f"""SELECT 'before' AS version, count(*) AS incoming FROM {T} VERSION AS OF {s0} WHERE split='incoming'
                  UNION ALL SELECT 'now', count(*) FROM {T} WHERE split='incoming'""").show()
    out.update(time_travel_rows=v_old, timestamp_travel_rows=ts_old)

    # ------------------------------------------------------------------ 4
    banner("4. Schema evolution — add a column without rewriting history")
    if "reading_time_sec" not in spark.table(T).columns:
        spark.sql(f"ALTER TABLE {T} ADD COLUMNS (reading_time_sec INT COMMENT 'n_tokens / 200 wpm * 60')")
        log("column reading_time_sec added (metadata-only change)")
    spark.sql(f"UPDATE {T} SET reading_time_sec = CAST(ceil(n_tokens * 0.3) AS INT) WHERE reading_time_sec IS NULL")
    s2 = current_snapshot(spark, T)
    old_cols = read_snapshot(spark, T, s0).columns
    new_cols = spark.table(T).columns
    log(f"columns at snapshot {s0}: {len(old_cols)} | now: {len(new_cols)} (+{sorted(set(new_cols) - set(old_cols))})")
    spark.sql(f"SELECT category, round(avg(reading_time_sec),1) AS avg_reading_sec FROM {T} GROUP BY category").show()
    out.update(snapshot_after_schema=s2, columns_before=old_cols, columns_after=new_cols)

    # ------------------------------------------------------------------ 5
    banner("5. Partition evolution — new layout for future data, old files untouched")
    spec_fields = spark.sql(f"SELECT * FROM {T}.partitions LIMIT 1").schema["partition"].dataType.fieldNames()
    if "ingest_ts_day" not in spec_fields:
        spark.sql(f"ALTER TABLE {T} ADD PARTITION FIELD days(ingest_ts)")
        log("partition spec evolved: (split, category) -> (split, category, days(ingest_ts))")
    else:
        log("partition field days(ingest_ts) already present")
    spark.sql(f"SELECT spec_id, count(*) AS files, sum(record_count) AS rows FROM {T}.files GROUP BY spec_id ORDER BY spec_id").show()

    # ------------------------------------------------------------------ 6
    banner("6. Safety net — accidental DELETE, then rollback_to_snapshot")
    good = current_snapshot(spark, T)
    before = count(spark)
    spark.sql(f"DELETE FROM {T} WHERE category = 'Sports'")
    after_delete = count(spark)
    log(f"oops: DELETE removed {before - after_delete} Sports rows ({before} -> {after_delete})")
    spark.sql(f"CALL {CATALOG}.system.rollback_to_snapshot('{T_REL}', {good})").show(truncate=False)
    restored = count(spark)
    log(f"rolled back to {good}: {restored} rows restored ({'OK' if restored == before else 'MISMATCH'})")
    out.update(rows_before_delete=before, rows_after_delete=after_delete, rows_restored=restored,
               rollback_snapshot=good)

    # ------------------------------------------------------------------ 7
    banner("7. Physical layout on HDFS — Iceberg metadata tables")
    spark.sql(f"""SELECT partition, record_count, file_count FROM {T}.partitions
                  ORDER BY record_count DESC""").show(12, truncate=False)
    files = spark.sql(f"SELECT count(*) AS n, round(sum(file_size_in_bytes)/1048576, 1) AS mb FROM {T}.files").collect()[0]
    manifests = spark.sql(f"SELECT count(*) FROM {T}.manifests").collect()[0][0]
    spark.sql(f"SELECT file_path, record_count, round(file_size_in_bytes/1024) AS kb FROM {T}.files LIMIT 3").show(3, truncate=110)
    log(f"data files: {files['n']} ({files['mb']} MB), manifests: {manifests}")
    out.update(data_files=files["n"], data_mb=files["mb"], manifests=manifests)

    # ------------------------------------------------------------------ 8
    if args.compact:
        banner("8. Compaction — rewrite_data_files merges small files")
        spark.sql(f"""CALL {CATALOG}.system.rewrite_data_files(
                        table => '{T_REL}', options => map('min-input-files', '2'))""").show(truncate=False)
        n_after = spark.sql(f"SELECT count(*) FROM {T}.files").collect()[0][0]
        log(f"data files: {files['n']} -> {n_after}")
        out["data_files_after_compaction"] = n_after

    banner("Snapshot log after the demo")
    show_snapshots(spark, 12)
    out["snapshot_final"] = current_snapshot(spark, T)
    record_run(spark, "lakehouse_demo", seconds=time.perf_counter() - t_start,
               rows=count(spark), snapshot_id=out["snapshot_final"])
    log(f"summary -> {write_json('lakehouse_demo.json', out)}")
    inc.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
