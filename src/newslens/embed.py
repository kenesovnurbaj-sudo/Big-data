"""Stage 05b: batch text embeddings distributed over the cluster.

Each executor's Python worker loads the sentence encoder ONCE (module-level
cache, spark.python.worker.reuse=true) and encodes its partitions with
mapInPandas — the most CPU-heavy stage, hence the one with the strongest
horizontal speed-up when laptops are added.

    python -m newslens.embed                        # all articles, MiniLM (384-d)
    python -m newslens.embed --backend word2vec     # pure-JVM fallback (no torch)
    python -m newslens.embed --limit 20000 --no-write   # quick throughput test
"""
from __future__ import annotations

import argparse
import os
import socket
import time

from .config import ARTICLES, EMBEDDING_MODEL, EMBEDDINGS, settings
from .utils import banner, log, record_run, write_json

_ENCODERS: dict = {}
OUT_SCHEMA = ("article_id STRING, split STRING, category STRING, label INT, title STRING, "
              "text STRING, text_clean STRING, worker_host STRING, embedding ARRAY<FLOAT>")
META_COLS = ["article_id", "split", "category", "label", "title", "text", "text_clean"]


def get_encoder(name: str = EMBEDDING_MODEL):
    """Cached SentenceTransformer (one per Python worker process)."""
    if name not in _ENCODERS:
        import torch
        torch.set_num_threads(int(os.environ.get("NEWSLENS_TORCH_THREADS", "1")))
        from sentence_transformers import SentenceTransformer
        _ENCODERS[name] = SentenceTransformer(name, device="cpu")
    return _ENCODERS[name]


def encode(texts: list[str], name: str = EMBEDDING_MODEL, batch_size: int = 128):
    import numpy as np
    vecs = get_encoder(name).encode(texts, batch_size=batch_size, normalize_embeddings=True,
                                    show_progress_bar=False, convert_to_numpy=True)
    return np.asarray(vecs, dtype=np.float32)


def make_embed_fn(model_name: str, batch_size: int):
    def embed_partitions(batches):
        host = os.environ.get("SPARK_LOCAL_HOSTNAME") or socket.gethostname()
        for pdf in batches:
            if pdf.empty:
                continue
            vecs = encode(pdf["text"].fillna("").tolist(), model_name, batch_size)
            out = pdf[META_COLS].copy()
            out["worker_host"] = host
            out["embedding"] = list(vecs)
            yield out
    return embed_partitions


def embed_minilm(spark, df, model_name: str, batch_size: int, partitions: int):
    return (df.select(*META_COLS).repartition(partitions)
              .mapInPandas(make_embed_fn(model_name, batch_size), schema=OUT_SCHEMA))


def embed_word2vec(spark, df, partitions: int, dim: int = 128):
    """Fallback: distributed Word2Vec (MLlib) averaged word vectors."""
    from pyspark.ml import Pipeline
    from pyspark.ml.feature import Normalizer, RegexTokenizer, StopWordsRemover, Word2Vec
    from pyspark.ml.functions import vector_to_array
    from pyspark.sql import functions as F
    pipe = Pipeline(stages=[
        RegexTokenizer(inputCol="text_clean", outputCol="tokens", pattern="\\s+", minTokenLength=2),
        StopWordsRemover(inputCol="tokens", outputCol="words"),
        Word2Vec(inputCol="words", outputCol="w2v", vectorSize=dim, minCount=3, seed=42,
                 numPartitions=max(1, partitions // 4), maxIter=3),
        Normalizer(inputCol="w2v", outputCol="vec", p=2.0),
    ])
    model = pipe.fit(df.filter("split = 'train'"))
    model.write().overwrite().save(settings().model_path("word2vec", "latest"))
    return (model.transform(df.repartition(partitions))
            .withColumn("worker_host", F.lit("jvm"))
            .withColumn("embedding", vector_to_array("vec", "float32"))
            .select(*META_COLS, "worker_host", "embedding"))


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--backend", choices=["minilm", "word2vec"], default="minilm")
    ap.add_argument("--model", default=EMBEDDING_MODEL)
    ap.add_argument("--batch-size", type=int, default=128)
    ap.add_argument("--limit", type=int, default=0, help="embed only N articles (benchmarks)")
    ap.add_argument("--partitions", type=int, default=0)
    ap.add_argument("--executors", type=int, default=None)
    ap.add_argument("--no-write", action="store_true", help="measure only (noop sink)")
    args = ap.parse_args(argv)

    from pyspark.sql import functions as F
    from .spark import cluster_info, current_snapshot, get_spark, read_snapshot, wait_for_executors
    s = settings()
    spark = get_spark("embed", executors=args.executors)
    n_exec = args.executors or s.num_workers
    hosts = wait_for_executors(spark, n_exec) if s.is_cluster else ["local"]
    banner(f"05b. Batch embeddings ({args.backend}) on executors {hosts}")

    if args.backend == "minilm":
        try:
            encode(["warm-up"], args.model)      # also verifies the model on the driver
        except Exception as e:
            log(f"sentence-transformers unavailable ({e}); falling back to word2vec")
            args.backend = "word2vec"

    snap = current_snapshot(spark, ARTICLES)
    df = read_snapshot(spark, ARTICLES, snap)
    if args.limit:
        df = df.orderBy(F.xxhash64("article_id")).limit(args.limit)
    n_rows = df.count()
    parts = args.partitions or max(8, spark.sparkContext.defaultParallelism * 2)

    out = (embed_minilm(spark, df, args.model, args.batch_size, parts) if args.backend == "minilm"
           else embed_word2vec(spark, df, parts))
    model_name = args.model if args.backend == "minilm" else "mllib-word2vec-128"

    t0 = time.perf_counter()
    if args.no_write:
        out.write.format("noop").mode("overwrite").save()
        per_host = {}
    else:
        (out.writeTo(EMBEDDINGS).using("iceberg")
            .partitionedBy("split")
            .tableProperty("format-version", "2")
            .tableProperty("newslens.embedding.backend", args.backend)
            .tableProperty("newslens.embedding.model", model_name)
            .tableProperty("newslens.source.snapshot", str(snap))
            .createOrReplace())
        per_host = {r["worker_host"]: r["count"]
                    for r in spark.table(EMBEDDINGS).groupBy("worker_host").count().collect()}
    seconds = round(time.perf_counter() - t0, 2)
    throughput = round(n_rows / seconds, 1) if seconds else None
    log(f"embedded {n_rows} articles in {seconds}s -> {throughput} articles/s; rows per laptop: {per_host}")

    report = {"backend": args.backend, "model": model_name, "rows": n_rows, "seconds": seconds,
              "throughput_rows_per_s": throughput, "partitions": parts, "source_snapshot": snap,
              "rows_per_worker_host": per_host, "cluster": cluster_info(spark)}
    write_json("embed_report.json" if not args.no_write else "embed_probe.json", report)
    record_run(spark, "embed", seconds=seconds, rows=n_rows, snapshot_id=snap,
               details={"backend": args.backend, "throughput": throughput, "per_host": per_host})
    spark.stop()


if __name__ == "__main__":
    main()
