"""Stage 05c: semantic search vs. keyword search.

Online path : vectors loaded once from Iceberg -> NumPy dot product (ms latency)
Batch path  : distributed k-NN — the query matrix is broadcast, every partition
              computes a local top-k with NumPy (mapInPandas), then a global
              top-k per query is chosen with a window function.

    python -m newslens.search query "AI chip"          # semantic vs keyword, top-5
    python -m newslens.search eval --queries 1000      # Precision@5 evaluation
"""
from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

import numpy as np

from .config import EMBEDDINGS, RESULTS_DIR, settings
from .search_core import l2_normalize, partition_topk, topk_indices
from .text import tokenize

DEMO_QUERIES = [
    "AI chip", "graphics processor for deep learning", "oil prices rise", "central bank interest rates",
    "world cup final", "olympic gold medal", "election results", "peace talks in the middle east",
    "mars rover discovers water", "computer virus spreads by email", "merger of two airlines",
    "tennis grand slam champion",
]


# ------------------------------------------------------------------ encoders
class QueryEncoder:
    """Encodes queries with the same backend that produced the corpus vectors."""

    def __init__(self, spark, backend: str, model: str):
        self.spark, self.backend, self.model = spark, backend, model
        self._w2v = None

    def encode(self, texts: list[str]) -> np.ndarray:
        if self.backend == "minilm":
            from .embed import encode
            return encode(texts, self.model)
        from pyspark.ml import PipelineModel
        from pyspark.ml.functions import vector_to_array
        from .train import prepare_texts
        if self._w2v is None:
            self._w2v = PipelineModel.load(settings().model_path("word2vec", "latest"))
        rows = (self._w2v.transform(prepare_texts(self.spark, texts))
                .select("qid", vector_to_array("vec").alias("v")).orderBy("qid").collect())
        return l2_normalize(np.array([r["v"] for r in rows], dtype=np.float32))


def table_props(spark, table: str) -> dict:
    return {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}


# ------------------------------------------------------------------ index
class SearchIndex:
    """In-memory index for the online path, cached on local disk per Iceberg snapshot."""

    def __init__(self, spark, cache_dir: Path = RESULTS_DIR / "index_cache"):
        from .spark import current_snapshot
        self.spark = spark
        props = table_props(spark, EMBEDDINGS)
        self.backend = props.get("newslens.embedding.backend", "minilm")
        self.model = props.get("newslens.embedding.model", "")
        self.snapshot = current_snapshot(spark, EMBEDDINGS)
        cache_dir.mkdir(parents=True, exist_ok=True)
        npz, meta_file = cache_dir / f"emb_{self.snapshot}.npy", cache_dir / f"meta_{self.snapshot}.parquet"
        if npz.exists() and meta_file.exists():
            import pandas as pd
            self.E = np.load(npz)
            self.meta = pd.read_parquet(meta_file)
            self.source = f"local cache (snapshot {self.snapshot})"
        else:
            t0 = time.perf_counter()
            pdf = spark.table(EMBEDDINGS).select(
                "article_id", "split", "category", "title", "text", "text_clean", "embedding").toPandas()
            self.E = l2_normalize(np.vstack(pdf.pop("embedding").to_numpy()))
            self.meta = pdf.reset_index(drop=True)
            np.save(npz, self.E)
            self.meta.to_parquet(meta_file)
            self.source = f"Iceberg {EMBEDDINGS} snapshot {self.snapshot} ({time.perf_counter() - t0:.1f}s)"
        self.encoder = QueryEncoder(spark, self.backend, self.model)
        self._padded = " " + self.meta["text_clean"].fillna("") + " "

    def semantic(self, query: str, k: int = 5) -> tuple[list[dict], float]:
        t0 = time.perf_counter()
        q = self.encoder.encode([query])[0]
        scores = self.E @ q
        idx = topk_indices(scores, k)
        ms = (time.perf_counter() - t0) * 1000
        return [self._row(i, float(scores[i])) for i in idx], ms

    def keyword(self, query: str, k: int = 5, mode: str = "and") -> tuple[list[dict], float]:
        """Exact-match keyword baseline: AND = every query term must occur."""
        t0 = time.perf_counter()
        toks = tokenize(query)
        if not toks:
            return [], 0.0
        hits = np.zeros(len(self.meta), dtype=np.int32)
        for tok in toks:
            hits += self._padded.str.contains(f" {tok} ", regex=False).to_numpy(dtype=np.int32)
        need = len(toks) if mode == "and" else 1
        cand = np.where(hits >= need)[0]
        order = cand[np.lexsort((cand, -hits[cand]))][:k]
        ms = (time.perf_counter() - t0) * 1000
        return [self._row(i, float(hits[i]) / len(toks)) for i in order], ms

    def _row(self, i: int, score: float) -> dict:
        r = self.meta.iloc[int(i)]
        return {"article_id": r["article_id"], "category": r["category"], "title": r["title"],
                "text": r["text"], "score": round(score, 4)}


# ------------------------------------------------------------------ batch eval
def make_topk_fn(bq, k: int):
    def topk_partitions(batches):
        import pandas as pd
        Q = bq.value
        for pdf in batches:
            if pdf.empty:
                continue
            E = np.vstack(pdf["embedding"].to_numpy()).astype(np.float32)
            idx, sc = partition_topk(E, Q, k)
            q_ids = np.repeat(np.arange(Q.shape[0]), idx.shape[1])
            flat = idx.ravel()
            yield pd.DataFrame({"qid": q_ids.astype("int32"),
                                "article_id": pdf["article_id"].to_numpy()[flat],
                                "category": pdf["category"].to_numpy()[flat],
                                "score": sc.ravel().astype("float32")})
    return topk_partitions


def evaluate(spark, n_queries: int = 1000, k: int = 5) -> dict:
    """Queries = titles of held-out test articles; corpus = train articles;
    a result is relevant if it has the same topic. Same query text for both systems."""
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window
    props = table_props(spark, EMBEDDINGS)
    enc = QueryEncoder(spark, props.get("newslens.embedding.backend", "minilm"),
                       props.get("newslens.embedding.model", ""))
    emb = spark.table(EMBEDDINGS)
    queries = (emb.filter("split = 'test'").orderBy(F.xxhash64("article_id"))
               .limit(n_queries).select("title", "category").toPandas())
    queries["qid"] = np.arange(len(queries), dtype=np.int32)
    t0 = time.perf_counter()
    Q = enc.encode(queries["title"].tolist())
    encode_s = time.perf_counter() - t0
    qdf = spark.createDataFrame(queries.rename(columns={"category": "q_category"}))
    corpus = emb.filter("split = 'train'").select("article_id", "category", "embedding")
    w = Window.partitionBy("qid").orderBy(F.desc("score"), "article_id")

    # --- semantic: distributed k-NN
    t0 = time.perf_counter()
    bq = spark.sparkContext.broadcast(Q)
    local = corpus.mapInPandas(make_topk_fn(bq, k), "qid INT, article_id STRING, category STRING, score FLOAT")
    sem = (local.withColumn("rank", F.row_number().over(w)).filter(F.col("rank") <= k)
           .join(qdf, "qid"))
    sem_stats = sem.groupBy("qid").agg(F.sum((F.col("category") == F.col("q_category")).cast("int")).alias("hits")) \
                   .agg((F.sum("hits") / F.lit(k * len(queries))).alias("p_at_k")).collect()[0]
    sem_s = time.perf_counter() - t0
    bq.unpersist()

    # --- keyword: inverted index built with Spark (explode = MapReduce-style map)
    t0 = time.perf_counter()
    from pyspark.ml.feature import StopWordsRemover
    sw = StopWordsRemover.loadDefaultStopWords("english")
    words = lambda col: F.array_distinct(F.filter(F.split(col, " "), lambda x: (F.length(x) > 1) & ~x.isin(sw)))  # noqa: E731
    index = (emb.filter("split = 'train'")
             .select("article_id", "category", F.explode(words(F.col("text_clean"))).alias("token")))
    from .text import clean_col, normalize_col
    qtok = (qdf.select("qid", "q_category", words(normalize_col(clean_col(F.col("title")))).alias("toks"))
            .withColumn("n_q", F.size("toks")).filter("n_q > 0")
            .select("qid", "q_category", "n_q", F.explode("toks").alias("token")))
    matched = (qtok.join(index, "token").groupBy("qid", "q_category", "n_q", "article_id", "category")
               .agg(F.count("*").alias("m")))
    w_kw = Window.partitionBy("qid").orderBy(F.desc("m"), "article_id")
    out = {}
    for mode, cond in (("and", F.col("m") == F.col("n_q")), ("or", F.lit(True))):
        top = matched.filter(cond).withColumn("rank", F.row_number().over(w_kw)).filter(F.col("rank") <= k)
        per_q = top.groupBy("qid").agg(F.sum((F.col("category") == F.col("q_category")).cast("int")).alias("hits"))
        r = per_q.agg(F.sum("hits").alias("hits"), F.count("*").alias("answered")).collect()[0]
        out[mode] = {"p_at_k": round((r["hits"] or 0) / (k * len(queries)), 4),
                     "zero_result_rate": round(1 - (r["answered"] or 0) / len(queries), 4)}
    kw_s = time.perf_counter() - t0

    result = {
        "queries": len(queries), "k": k, "corpus": "train split", "relevance": "same topic",
        "backend": enc.backend, "model": enc.model,
        "semantic": {"p_at_k": round(float(sem_stats["p_at_k"]), 4), "zero_result_rate": 0.0,
                     "seconds": round(sem_s, 2), "query_encoding_seconds": round(encode_s, 2)},
        "keyword_and": {**out["and"], "seconds": round(kw_s, 2)},
        "keyword_or": out["or"],
    }
    return result


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    q = sub.add_parser("query")
    q.add_argument("text", nargs="+")
    q.add_argument("-k", type=int, default=5)
    e = sub.add_parser("eval")
    e.add_argument("--queries", type=int, default=1000)
    e.add_argument("-k", type=int, default=5)
    args = ap.parse_args(argv)

    from .spark import get_spark
    from .utils import banner, log, record_run, write_json
    spark = get_spark("search")
    if args.cmd == "query":
        idx = SearchIndex(spark)
        query = " ".join(args.text)
        for name, (res, ms) in (("SEMANTIC", idx.semantic(query, args.k)), ("KEYWORD (AND)", idx.keyword(query, args.k))):
            banner(f"{name} results for '{query}'  ({ms:.1f} ms)")
            for r in res or [{"title": "-- no results --", "category": "", "score": 0}]:
                print(f"  {r['score']:>6}  [{r['category']:8}] {r['title']}")
    else:
        banner("05c. Search evaluation: Precision@k, semantic vs keyword")
        t0 = time.perf_counter()
        res = evaluate(spark, args.queries, args.k)
        idx = SearchIndex(spark)
        demo = {}
        lat_s, lat_k = [], []
        for qtext in DEMO_QUERIES:
            s_res, s_ms = idx.semantic(qtext, 3)
            k_res, k_ms = idx.keyword(qtext, 3)
            lat_s.append(s_ms)
            lat_k.append(k_ms)
            demo[qtext] = {"semantic": [(r["category"], r["title"]) for r in s_res],
                           "keyword": [(r["category"], r["title"]) for r in k_res]}
        res["online_latency_ms"] = {"semantic_median": round(float(np.median(lat_s)), 1),
                                    "keyword_median": round(float(np.median(lat_k)), 1),
                                    "index_rows": int(idx.E.shape[0]), "index_source": idx.source}
        res["demo_queries"] = demo
        print(json.dumps({k: v for k, v in res.items() if k != "demo_queries"}, indent=2))
        for qtext, d in list(demo.items())[:4]:
            print(f"\n  '{qtext}'\n    semantic: {d['semantic'][:2]}\n    keyword : {d['keyword'][:2] or 'NO RESULTS'}")
        log(f"report -> {write_json('search_eval.json', res)}")
        record_run(spark, "search_eval", seconds=time.perf_counter() - t0, rows=res["queries"],
                   details={"semantic_p5": res["semantic"]["p_at_k"],
                            "keyword_and_p5": res["keyword_and"]["p_at_k"]})
    spark.stop()


if __name__ == "__main__":
    main()
