"""Stage 01-02: download AG News, land it in the HDFS raw zone, and generate
the x10 / x50 scale-up corpora *with Spark* (distributed generation).

    python -m newslens.ingest                    # download + put to HDFS + validate
    python -m newslens.ingest --scale 10 50      # + build scaled raw corpora
    python -m newslens.ingest --skip-download --scale 10

Raw zone layout (Hive-style partition dirs => Spark discovers `split`):
    /newslens/raw/ag_news/split=train/ag_news_train.csv
    /newslens/raw/ag_news/split=test/ag_news_test.csv
    /newslens/raw/ag_news_x10/split=train/part-*.csv ...
"""
from __future__ import annotations

import argparse
import hashlib
import io
import json
import tarfile
import urllib.request
from pathlib import Path

from .config import DOWNLOAD_DIR, settings
from .utils import Timer, banner, log, now_utc, record_run, write_json

SOURCES = {
    "github": {
        "train": "https://raw.githubusercontent.com/mhjabreel/CharCnn_Keras/master/data/ag_news_csv/train.csv",
        "test": "https://raw.githubusercontent.com/mhjabreel/CharCnn_Keras/master/data/ag_news_csv/test.csv",
    },
    "fastai": {"tgz": "https://s3.amazonaws.com/fast-ai-nlp/ag_news_csv.tgz"},
}
# Published checksums (torchtext) => reproducible, verified input
MD5 = {"train": "b1a00f826fdfbd249f79597b59e1dc12", "test": "d52ea96a97a2d943681189a97654912d"}
EXPECTED_ROWS = {"train": 120_000, "test": 7_600}
RAW_SCHEMA = "class_index INT, title STRING, description STRING"


def md5sum(path: Path) -> str:
    h = hashlib.md5()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def download(source: str = "github", out_dir: Path = DOWNLOAD_DIR) -> dict[str, Path]:
    out_dir.mkdir(parents=True, exist_ok=True)
    files = {s: out_dir / f"{s}.csv" for s in ("train", "test")}
    if all(p.exists() and md5sum(p) == MD5[s] for s, p in files.items()):
        log(f"AG News already downloaded and verified in {out_dir}")
        return files
    try:
        if source == "github":
            for split, url in SOURCES["github"].items():
                log(f"downloading {url}")
                urllib.request.urlretrieve(url, files[split])
        else:
            raise RuntimeError("use fastai mirror")
    except Exception as e:  # fall back to the fast.ai mirror (same files)
        log(f"primary source failed ({e}); trying fast.ai mirror")
        data = urllib.request.urlopen(SOURCES["fastai"]["tgz"]).read()
        with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as tar:
            for split in ("train", "test"):
                member = next(m for m in tar.getmembers() if m.name.endswith(f"/{split}.csv"))
                files[split].write_bytes(tar.extractfile(member).read())
    for split, p in files.items():
        got = md5sum(p)
        status = "OK" if got == MD5[split] else f"MISMATCH (expected {MD5[split]})"
        log(f"{p.name}: {p.stat().st_size / 2**20:.1f} MB, md5 {got} {status}")
    return files


def read_raw(spark, path: str):
    """Schema-driven reader: any corpus with (class_index, title, description)
    CSV files under split=<name>/ directories can be dropped in unchanged."""
    return (spark.read.schema(RAW_SCHEMA)
            .option("header", "false").option("quote", '"').option("escape", '"')
            .option("mode", "PERMISSIVE")
            .csv(path))


def land_in_hdfs(spark, files: dict[str, Path]) -> list[dict]:
    s = settings()
    manifest = []
    for split, local in files.items():
        dest = f"{s.raw_path(1)}/split={split}/ag_news_{split}.csv"
        from .spark import hdfs_put
        hdfs_put(spark, local, dest)
        manifest.append({"split": split, "hdfs_path": dest, "bytes": local.stat().st_size,
                         "md5": md5sum(local), "ingested_at": now_utc().isoformat()})
        log(f"put {local.name} -> {dest}")
    from .spark import hdfs_write_text
    hdfs_write_text(spark, f"{s.raw_path(1)}/_manifest.json", json.dumps(manifest, indent=2))
    return manifest


def validate(spark, path: str) -> dict:
    from pyspark.sql import functions as F
    df = read_raw(spark, path)
    by = (df.groupBy("split", "class_index").count().orderBy("split", "class_index").collect())
    counts = {}
    for r in by:
        counts.setdefault(r["split"], {})[str(r["class_index"])] = r["count"]
    bad = df.filter(F.col("class_index").isNull() | F.col("title").isNull()).count()
    totals = {k: sum(v.values()) for k, v in counts.items()}
    log(f"rows per split: {totals}; malformed rows: {bad}")
    for split, n in EXPECTED_ROWS.items():
        if path.endswith("ag_news") and totals.get(split) != n:
            log(f"WARNING: expected {n} {split} rows, found {totals.get(split)}")
    return {"per_split_class": counts, "totals": totals, "malformed": bad}


def scale_up(spark, factor: int) -> dict:
    """Replicate + perturb the base corpus x`factor` in a distributed Spark job.
    Replica 0 is the original; replicas >0 drop ~10% of description tokens chosen
    by a deterministic hash, so copies are distinct (dedup keeps them) and the
    experiment is reproducible run-to-run."""
    from pyspark.sql import functions as F
    s = settings()
    base = read_raw(spark, s.raw_path(1))
    reps = spark.range(factor).withColumnRenamed("id", "replica")
    perturbed = F.expr(
        "CASE WHEN replica = 0 THEN description ELSE array_join(filter(split(description, ' '), "
        "(w, i) -> pmod(hash(w, i, replica, title), 10) <> 0), ' ') END")
    out = (base.crossJoin(F.broadcast(reps))
           .withColumn("description", perturbed)
           .select("class_index", "title", "description", "split")
           .repartition(max(8, factor * 2)))
    dest = s.raw_path(factor)
    (out.write.mode("overwrite").partitionBy("split")
        .option("header", "false").option("quoteAll", "true").option("escape", '"')
        .csv(dest))
    from .spark import du_bytes
    size = du_bytes(spark, dest)
    log(f"x{factor} corpus written to {dest} ({size / 2**20:.0f} MB)")
    return {"factor": factor, "path": dest, "bytes": size}


def print_block_report(spark, path: str, limit: int = 12) -> list[dict]:
    from .spark import block_report
    rows = block_report(spark, path)
    print(f"\n  HDFS block placement under {path}  ({len(rows)} blocks)")
    print(f"  {'file':58} {'blk':>3} {'MB':>6} {'rep':>3}  datanodes")
    for r in rows[:limit]:
        print(f"  {r['file'][-58:]:58} {r['block']:>3} {r['size_mb']:>6} {r['replication']:>3}  {r['hosts']}")
    if len(rows) > limit:
        print(f"  ... {len(rows) - limit} more blocks")
    return rows


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--source", choices=["github", "fastai"], default="github")
    ap.add_argument("--skip-download", action="store_true", help="raw zone already populated")
    ap.add_argument("--scale", type=int, nargs="*", default=[], help="scale-up factors, e.g. 10 50")
    args = ap.parse_args(argv)

    from .spark import current_snapshot, get_spark  # noqa: F401
    s = settings()
    spark = get_spark("ingest")
    t = Timer()
    report = {"mode": s.mode, "raw_path": s.raw_path(1)}

    if not args.skip_download:
        banner("01. Source -> 02. HDFS raw zone")
        with t("download"):
            files = download(args.source)
        with t("hdfs_put"):
            report["manifest"] = land_in_hdfs(spark, files)
        report["blocks"] = print_block_report(spark, s.raw_path(1))

    with t("validate"):
        report["validation"] = validate(spark, s.raw_path(1))
    record_run(spark, "ingest", seconds=sum(t.seconds.values()),
               rows=sum(report["validation"]["totals"].values()), details=t.seconds)

    for k in args.scale:
        banner(f"Scale-up x{k} (distributed generation with Spark)")
        with t(f"scale_x{k}"):
            info = scale_up(spark, k)
        info["seconds"] = t.seconds[f"scale_x{k}"]
        info["blocks"] = print_block_report(spark, s.raw_path(k), limit=8)
        report.setdefault("scaled", []).append(info)
        record_run(spark, f"scale_x{k}", seconds=info["seconds"], scale=k,
                   details={"bytes": info["bytes"]})

    report["timings"] = t.seconds
    log(f"report -> {write_json('ingest_report.json', report)}")
    spark.stop()


if __name__ == "__main__":
    main()
