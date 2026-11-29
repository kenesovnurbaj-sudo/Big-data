"""Reproducible scaling experiment (Objective 03: "Scale").

Independent variables : data scale (x1, x10, x50) x executors (1, 2, 3 laptops)
                        + single-node baselines (Spark local mode, pure pandas)
Dependent variables   : wall-clock time, throughput (rows/s), speed-up, efficiency
Stages                : process (clean+dedup+join+Iceberg write), train (TF-IDF+LR,
                        fixed 10 iterations), embed (MiniLM, fixed number of rows)

Every configuration runs in a FRESH Spark application (subprocess) so executor
count is controlled exactly (spark.cores.max) and caches never leak between runs.

    python -m newslens.benchmark grid               # default grid (~1-2 h on 3 laptops)
    python -m newslens.benchmark grid --quick       # x1/x10, 1 repeat (~15 min)
    python -m newslens.benchmark pandas-baseline --scales 1 10
    python -m newslens.benchmark summary
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
import zlib
from statistics import median

from .config import ARTICLES, BENCHMARKS, REPO_DIR, results_path, settings
from .utils import append_jsonl, banner, log, new_run_id, now_utc

JSONL = "benchmarks/benchmarks.jsonl"
BENCH_SINK = f"{ARTICLES}_bench"


# ------------------------------------------------------------------ one run
def run_one(stage: str, scale: int, executors: int, repeat: int, embed_rows: int, sink: str) -> dict:
    from pyspark.sql import functions as F
    from .ingest import read_raw
    from .spark import cluster_info, get_spark, table_exists, target_partitions, wait_for_executors
    s = settings()
    local = executors == 0 or not s.is_cluster
    master = f"local[{s.executor_cores}]" if local else None
    spark = get_spark(f"bench-{stage}-x{scale}-e{executors}", master=master,
                      executors=None if local else executors)
    hosts = ["local"] if local else wait_for_executors(spark, executors)
    spark.range(10_000).selectExpr("sum(id)").collect()          # warm-up JVM / executors

    rows, t = 0, 0.0
    if stage == "process":
        from .process import ensure_categories, transform
        cats = ensure_categories(spark)
        raw = read_raw(spark, s.raw_path(scale))
        parts = target_partitions(spark, None if local else executors)
        if raw.rdd.getNumPartitions() < parts:
            raw = raw.repartition(parts)
        out, _ = transform(spark, raw, cats, new_run_id("bench"))
        t0 = time.perf_counter()
        if sink == "iceberg":
            out.writeTo(BENCH_SINK).using("iceberg").createOrReplace()
            t = time.perf_counter() - t0
            rows = spark.table(BENCH_SINK).count()
        else:
            out.write.format("noop").mode("overwrite").save()
            t = time.perf_counter() - t0
            rows = out.count()
    elif stage == "train":
        from .process import table_for_scale
        from .train import build_pipeline
        table = table_for_scale(scale)
        if not table_exists(spark, table):
            raise SystemExit(f"{table} missing — run: python -m newslens.process --scale {scale}")
        train = (spark.table(table).filter("split = 'train'").select("label", "text_clean")
                 .repartition(target_partitions(spark, None if local else executors)).cache())
        rows = train.count()
        pipe = build_pipeline(num_features=1 << 18, reg_param=1e-4, max_iter=10, bigrams=False)
        t0 = time.perf_counter()
        pipe.fit(train)
        t = time.perf_counter() - t0
    elif stage == "embed":
        from .embed import embed_minilm
        from .config import EMBEDDING_MODEL
        df = spark.table(ARTICLES).orderBy(F.xxhash64("article_id")).limit(embed_rows).cache()
        rows = df.count()
        parts = max(8, (len(hosts) if not local else 1) * s.executor_cores * 2)
        t0 = time.perf_counter()
        embed_minilm(spark, df, EMBEDDING_MODEL, 128, parts).write.format("noop").mode("overwrite").save()
        t = time.perf_counter() - t0
    else:
        raise ValueError(stage)

    info = cluster_info(spark)
    rec = {"run_id": new_run_id("bench"), "ts": now_utc().isoformat(), "stage": stage, "scale": scale,
           "mode": "spark-local" if local else "spark-cluster", "executors": 0 if local else len(hosts),
           "requested_executors": executors, "cores": s.executor_cores * (1 if local else max(1, len(hosts))),
           "repeat": repeat, "rows": int(rows), "seconds": round(t, 3),
           "rows_per_s": round(rows / t, 1) if t else None, "hosts": ",".join(info["executor_hosts"]),
           "sink": sink if stage == "process" else "noop"}
    append_jsonl(JSONL, rec)
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {BENCHMARKS} (
        run_id STRING, ts STRING, stage STRING, scale INT, mode STRING, executors INT,
        requested_executors INT, cores INT, repeat INT, rows BIGINT, seconds DOUBLE,
        rows_per_s DOUBLE, hosts STRING, sink STRING) USING iceberg""")
    spark.createDataFrame([rec], spark.table(BENCHMARKS).schema).writeTo(BENCHMARKS).append()
    log(f"RESULT {stage} x{scale} executors={rec['executors']}: {rec['seconds']}s, {rec['rows_per_s']} rows/s")
    spark.stop()
    return rec


# ------------------------------------------------------------------ pandas baseline
def pandas_baseline(scales: list[int]) -> None:
    """Same cleaning + dedup logic in a single pandas process on one laptop."""
    import pandas as pd
    from .config import DOWNLOAD_DIR
    from .text import build_text, normalize_text
    for k in scales:
        t0 = time.perf_counter()
        frames = []
        for split in ("train", "test"):
            f = pd.read_csv(DOWNLOAD_DIR / f"{split}.csv", header=None,
                            names=["class_index", "title", "description"])
            f["split"] = split
            frames.append(f)
        base = pd.concat(frames, ignore_index=True)
        reps = []
        for r in range(k):  # same idea as the Spark scale-up: drop ~10% words in copies
            c = base.copy()
            if r:
                c["description"] = [" ".join(w for i, w in enumerate(str(d).split(" "))
                                             if zlib.crc32(f"{w}|{i}|{r}".encode()) % 10 != 0) for d in c["description"]]
            reps.append(c)
        df = pd.concat(reps, ignore_index=True)
        t_load = time.perf_counter() - t0
        t1 = time.perf_counter()
        df["text"] = [build_text(a, b) for a, b in zip(df["title"].astype(str), df["description"].astype(str))]
        df["text_clean"] = [normalize_text(x) for x in df["text"]]
        df = df[df["text_clean"].str.count(" ") >= 2]
        df = df.drop_duplicates(["split", "text_clean"])
        t = time.perf_counter() - t1
        rec = {"run_id": new_run_id("bench"), "ts": now_utc().isoformat(), "stage": "process", "scale": k,
               "mode": "pandas", "executors": 0, "requested_executors": 0, "cores": 1, "repeat": 0,
               "rows": int(len(df)), "seconds": round(t, 3), "rows_per_s": round(len(df) / t, 1),
               "hosts": os.uname().nodename, "sink": "memory", "load_seconds": round(t_load, 2)}
        append_jsonl(JSONL, rec)
        log(f"RESULT pandas x{k}: {rec['seconds']}s ({rec['rows_per_s']} rows/s), load {t_load:.1f}s")


# ------------------------------------------------------------------ grid
DEFAULT_GRID = {
    "process": {"scales": [1, 10, 50], "executors": [0, 1, 2, 3]},
    "train": {"scales": [1, 10], "executors": [1, 2, 3]},
    "embed": {"scales": [1], "executors": [1, 2, 3]},
}


def _sub(*args: str) -> int:
    env = dict(os.environ, PYTHONPATH=str(REPO_DIR / "src") + os.pathsep + os.environ.get("PYTHONPATH", ""))
    cmd = [sys.executable, "-m", "newslens.benchmark", *args]
    log("$ " + " ".join(cmd[2:]))
    return subprocess.call(cmd, env=env, cwd=REPO_DIR)


def grid(stages, scales, executors, repeats, embed_rows, sink, quick):
    plan = []
    for stage in stages:
        g = DEFAULT_GRID[stage]
        sc = [x for x in (scales or g["scales"]) if stage != "embed" or x == 1]
        if quick:
            sc = [x for x in sc if x <= 10]
        ex = executors or g["executors"]
        if not settings().is_cluster:
            ex = [0]
        for k in sc:
            for e in ex:
                for r in range(1 if quick else repeats):
                    plan.append((stage, k, e, r))
    # train on scale k needs lake.news.articles_x{k}
    need = sorted({k for (st, k, _, _) in plan if st == "train" and k > 1})
    for k in need:
        _sub("prepare", "--scale", str(k))
    banner(f"benchmark plan: {len(plan)} runs")
    failures = 0
    for i, (stage, k, e, r) in enumerate(plan, 1):
        log(f"[{i}/{len(plan)}] stage={stage} scale=x{k} executors={e or 'local'} repeat={r}")
        rc = _sub("run-one", "--stage", stage, "--scale", str(k), "--executors", str(e), "--repeat", str(r),
                  "--embed-rows", str(embed_rows), "--sink", sink)
        failures += rc != 0
    log(f"grid finished, failures: {failures}")
    summary()


def load_records() -> list[dict]:
    p = results_path(JSONL)
    if not p.exists():
        return []
    return [json.loads(line) for line in p.read_text().splitlines() if line.strip()]


def summary() -> list[dict]:
    recs = load_records()
    if not recs:
        log("no benchmark records yet")
        return []
    groups: dict[tuple, list[float]] = {}
    rows_of: dict[tuple, int] = {}
    for r in recs:
        key = (r["stage"], r["scale"], r["mode"], r["executors"])
        groups.setdefault(key, []).append(r["seconds"])
        rows_of[key] = r["rows"]
    out = []
    for (stage, scale, mode, ex), secs in sorted(groups.items()):
        base = groups.get((stage, scale, "spark-cluster", 1))
        med = median(secs)
        sp = round(median(base) / med, 2) if base and mode == "spark-cluster" else None
        out.append({"stage": stage, "scale": scale, "mode": mode, "executors": ex, "runs": len(secs),
                    "median_s": round(med, 2), "min_s": round(min(secs), 2), "max_s": round(max(secs), 2),
                    "rows": rows_of[(stage, scale, mode, ex)],
                    "rows_per_s": round(rows_of[(stage, scale, mode, ex)] / med, 1),
                    "speedup_vs_1": sp, "efficiency": round(sp / ex, 2) if sp and ex else None})
    print(f"\n{'stage':8} {'scale':>5} {'mode':14} {'exec':>4} {'runs':>4} {'median s':>9} {'rows/s':>11} {'speedup':>8} {'eff':>5}")
    for r in out:
        print(f"{r['stage']:8} {'x' + str(r['scale']):>5} {r['mode']:14} {r['executors']:>4} {r['runs']:>4} "
              f"{r['median_s']:>9} {r['rows_per_s']:>11} {str(r['speedup_vs_1'] or ''):>8} {str(r['efficiency'] or ''):>5}")
    import csv
    with results_path("benchmarks", "summary.csv").open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(out[0].keys()))
        w.writeheader()
        w.writerows(out)
    return out


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    g = sub.add_parser("grid")
    g.add_argument("--stages", nargs="*", default=["process", "train", "embed"])
    g.add_argument("--scales", nargs="*", type=int)
    g.add_argument("--executors", nargs="*", type=int, help="0 = Spark local mode baseline")
    g.add_argument("--repeats", type=int, default=2)
    g.add_argument("--embed-rows", type=int, default=20_000)
    g.add_argument("--sink", choices=["iceberg", "noop"], default="iceberg")
    g.add_argument("--quick", action="store_true")
    o = sub.add_parser("run-one")
    o.add_argument("--stage", required=True)
    o.add_argument("--scale", type=int, default=1)
    o.add_argument("--executors", type=int, default=3)
    o.add_argument("--repeat", type=int, default=0)
    o.add_argument("--embed-rows", type=int, default=20_000)
    o.add_argument("--sink", default="iceberg")
    p = sub.add_parser("prepare")
    p.add_argument("--scale", type=int, required=True)
    b = sub.add_parser("pandas-baseline")
    b.add_argument("--scales", nargs="*", type=int, default=[1, 10])
    sub.add_parser("summary")
    a = ap.parse_args(argv)

    if a.cmd == "grid":
        grid(a.stages, a.scales, a.executors, a.repeats, a.embed_rows, a.sink, a.quick)
    elif a.cmd == "run-one":
        run_one(a.stage, a.scale, a.executors, a.repeat, a.embed_rows, a.sink)
    elif a.cmd == "prepare":
        from .process import run, table_for_scale
        from .spark import get_spark, table_exists
        spark = get_spark(f"prepare-x{a.scale}")
        if not table_exists(spark, table_for_scale(a.scale)):
            run(spark, a.scale, collect_stats=False)
        spark.stop()
    elif a.cmd == "pandas-baseline":
        pandas_baseline(a.scales)
    else:
        summary()


if __name__ == "__main__":
    main()
