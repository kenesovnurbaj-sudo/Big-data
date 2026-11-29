"""Stage 05a: distributed topic classifier with Spark MLlib.

    Input text -> Clean -> Tokenize -> StopWords -> (uni + bi)-gram HashingTF
               -> IDF -> L2 normalise -> multinomial Logistic Regression (L-BFGS)

    python -m newslens.train                # train, evaluate, save model, write predictions
    python -m newslens.train --tune         # + TrainValidationSplit over regParam
    python -m newslens.train --predict "Apple announces a new artificial intelligence chip."

Reproducibility: the exact Iceberg snapshot used for training is recorded in
lake.news.model_metrics and pinned with an Iceberg TAG (model_<version>).
"""
from __future__ import annotations

import argparse
import json
import time

from .config import ARTICLES, MODEL_METRICS, PREDICTIONS, results_path, settings
from .text import LABELS, clean_col, normalize_col
from .utils import banner, log, now_utc, record_run, write_json


def build_pipeline(num_features: int = 1 << 18, reg_param: float = 1e-5, max_iter: int = 200,
                   bigrams: bool = True):
    from pyspark.ml import Pipeline
    from pyspark.ml.classification import LogisticRegression
    from pyspark.ml.feature import (IDF, HashingTF, NGram, Normalizer, RegexTokenizer,
                                    SQLTransformer, StopWordsRemover)

    stages = [
        RegexTokenizer(inputCol="text_clean", outputCol="tokens", pattern="\\s+", minTokenLength=2),
        StopWordsRemover(inputCol="tokens", outputCol="words"),
    ]
    if bigrams:
        # unigrams + bigrams hashed into ONE feature space: half the model size of two
        # separate spaces (memory per task!) and no VectorAssembler (streaming-friendly)
        stages += [
            NGram(n=2, inputCol="words", outputCol="bigrams"),
            SQLTransformer(statement="SELECT *, concat(words, bigrams) AS terms FROM __THIS__"),
            HashingTF(inputCol="terms", outputCol="tf", numFeatures=num_features),
        ]
    else:
        stages += [HashingTF(inputCol="words", outputCol="tf", numFeatures=num_features)]
    stages += [
        IDF(inputCol="tf", outputCol="tfidf", minDocFreq=2),
        Normalizer(inputCol="tfidf", outputCol="features", p=2.0),
        LogisticRegression(featuresCol="features", labelCol="label", family="multinomial",
                           maxIter=max_iter, regParam=reg_param, elasticNetParam=0.0,
                           standardization=False, tol=1e-6),
    ]
    return Pipeline(stages=stages)


def prepare_texts(spark, texts: list[str]):
    """Raw sentences -> DataFrame with the same preprocessing as the batch job."""
    from pyspark.sql import functions as F
    df = spark.createDataFrame([(i, t) for i, t in enumerate(texts)], "qid INT, raw STRING")
    return (df.withColumn("text", clean_col(F.col("raw")))
              .withColumn("text_clean", normalize_col(F.col("text"))))


def with_readable_output(pred):
    """Add predicted_category + per-class probability array."""
    from pyspark.ml.functions import vector_to_array
    from pyspark.sql import functions as F
    labels = F.array(*[F.lit(x) for x in LABELS])
    return (pred.withColumn("probabilities", vector_to_array("probability"))
                .withColumn("predicted_label", F.col("prediction").cast("int"))
                .withColumn("predicted_category", F.element_at(labels, F.col("predicted_label") + 1))
                .withColumn("confidence", F.array_max("probabilities")))


def predict_texts(spark, model, texts: list[str]) -> list[dict]:
    rows = with_readable_output(model.transform(prepare_texts(spark, texts))) \
        .select("qid", "raw", "predicted_category", "probabilities").orderBy("qid").collect()
    return [{"text": r["raw"], "category": r["predicted_category"],
             "probabilities": dict(zip(LABELS, [round(p, 4) for p in r["probabilities"]]))} for r in rows]


def load_model(spark, version: str = "latest"):
    from pyspark.ml import PipelineModel
    return PipelineModel.load(settings().model_path("tfidf_lr", version))


def evaluate(pred) -> dict:
    """Accuracy, weighted/macro F1, per-class P/R/F1 and confusion matrix."""
    from pyspark.ml.evaluation import MulticlassClassificationEvaluator
    ev = MulticlassClassificationEvaluator(labelCol="label", predictionCol="prediction")
    metrics = {m: ev.setMetricName(m).evaluate(pred)
               for m in ("accuracy", "f1", "weightedPrecision", "weightedRecall")}
    cm_rows = pred.groupBy("label", "prediction").count().collect()
    k = len(LABELS)
    cm = [[0] * k for _ in range(k)]
    for r in cm_rows:
        cm[int(r["label"])][int(r["prediction"])] = int(r["count"])
    per_class = {}
    for i, name in enumerate(LABELS):
        tp = cm[i][i]
        fp = sum(cm[j][i] for j in range(k)) - tp
        fn = sum(cm[i]) - tp
        p = tp / (tp + fp) if tp + fp else 0.0
        r = tp / (tp + fn) if tp + fn else 0.0
        per_class[name] = {"precision": round(p, 4), "recall": round(r, 4),
                           "f1": round(2 * p * r / (p + r), 4) if p + r else 0.0, "support": sum(cm[i])}
    metrics["f1_macro"] = sum(v["f1"] for v in per_class.values()) / k
    metrics = {m: round(v, 4) for m, v in metrics.items()}
    return {"metrics": metrics, "per_class": per_class, "confusion_matrix": cm, "labels": LABELS}


def tag_training_snapshot(spark, version: str, snapshot_id: int) -> str | None:
    tag = f"model_{version}"
    try:
        spark.sql(f"ALTER TABLE {ARTICLES} CREATE TAG IF NOT EXISTS {tag} AS OF VERSION {snapshot_id} RETAIN 365 DAYS")
        return tag
    except Exception as e:  # tags need Iceberg >= 1.2 SQL extensions
        log(f"could not create tag ({e.__class__.__name__}); snapshot id is still recorded")
        return None


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--tune", action="store_true", help="TrainValidationSplit over regParam")
    # regParam ~ 1/(C * n_train): sklearn's C=1 on 120k articles -> ~1e-5
    ap.add_argument("--reg", type=float, default=1e-5)
    ap.add_argument("--max-iter", type=int, default=200)
    ap.add_argument("--features", type=int, default=18, help="log2 of HashingTF size")
    ap.add_argument("--unigrams-only", action="store_true")
    ap.add_argument("--predict", nargs="*", help="only classify the given sentences with the latest model")
    args = ap.parse_args(argv)

    from pyspark.sql import functions as F
    from .spark import cluster_info, current_snapshot, get_spark, read_snapshot, target_partitions
    spark = get_spark("train")
    s = settings()

    if args.predict:
        model = load_model(spark)
        for r in predict_texts(spark, model, args.predict):
            print(json.dumps(r, indent=2))
        spark.stop()
        return

    banner("05a. Spark MLlib: TF-IDF + Logistic Regression")
    snap = current_snapshot(spark, ARTICLES)
    data = read_snapshot(spark, ARTICLES, snap).select(
        "article_id", "split", "label", "category", "title", "text", "text_clean")
    parts = target_partitions(spark)
    train = data.filter("split = 'train'").repartition(parts).cache()
    test = data.filter("split = 'test'").repartition(parts).cache()
    n_train, n_test = train.count(), test.count()
    log(f"training snapshot {snap}: train {n_train}, test {n_test}, {parts} partitions, cluster {cluster_info(spark)}")

    pipe = build_pipeline(1 << args.features, args.reg, args.max_iter, bigrams=not args.unigrams_only)
    params = {"num_features": 1 << args.features, "reg_param": args.reg, "max_iter": args.max_iter,
              "bigrams": not args.unigrams_only}
    t0 = time.perf_counter()
    if args.tune:
        from pyspark.ml.evaluation import MulticlassClassificationEvaluator
        from pyspark.ml.tuning import ParamGridBuilder, TrainValidationSplit
        lr = pipe.getStages()[-1]
        grid = ParamGridBuilder().addGrid(lr.regParam, [3e-6, 1e-5, 3e-5, 1e-4]).build()
        tvs = TrainValidationSplit(estimator=pipe, estimatorParamMaps=grid, trainRatio=0.9, seed=42,
                                   evaluator=MulticlassClassificationEvaluator(metricName="accuracy"),
                                   parallelism=2)
        tvs_model = tvs.fit(train)
        model = tvs_model.bestModel
        scores = dict(zip([g[lr.regParam] for g in grid], tvs_model.validationMetrics))
        params["reg_param"] = model.stages[-1].getRegParam()
        params["validation_accuracy_by_reg"] = scores
        log(f"validation accuracy by regParam: {scores} -> best {params['reg_param']}")
    else:
        model = pipe.fit(train)
    train_seconds = round(time.perf_counter() - t0, 2)
    lr_model = model.stages[-1]
    iterations = lr_model.summary.totalIterations if lr_model.hasSummary else None
    log(f"trained in {train_seconds}s, L-BFGS iterations: {iterations}")

    pred = with_readable_output(model.transform(test)).cache()
    ev = evaluate(pred)
    m = ev["metrics"]
    log(f"TEST accuracy {m['accuracy']:.4f} | weighted F1 {m['f1']:.4f} | macro F1 {m['f1_macro']:.4f} "
        f"(target >= 0.90: {'PASS' if m['accuracy'] >= 0.90 else 'FAIL'})")
    for name, v in ev["per_class"].items():
        print(f"    {name:9} P={v['precision']:.3f} R={v['recall']:.3f} F1={v['f1']:.3f} n={v['support']}")

    version = now_utc().strftime("%Y%m%dT%H%M%S")
    for v in (version, "latest"):
        model.write().overwrite().save(s.model_path("tfidf_lr", v))
    log(f"model saved to {s.model_path('tfidf_lr', version)} (+ latest)")
    tag = tag_training_snapshot(spark, version, snap)

    # predictions for test + incoming articles -> Iceberg (gold)
    scored = with_readable_output(model.transform(
        spark.table(ARTICLES).filter("split IN ('test', 'incoming')")))
    (scored.select("article_id", "split", "category", "label", "predicted_label", "predicted_category",
                   "confidence", "probabilities", F.lit(version).alias("model_version"),
                   F.current_timestamp().alias("predicted_at"))
           .writeTo(PREDICTIONS).using("iceberg").partitionedBy("split").createOrReplace())

    errors = (pred.filter("label <> predicted_label").orderBy(F.desc("confidence"))
              .select("title", "category", "predicted_category", F.round("confidence", 3).alias("conf")).limit(15))
    print("  Most confident mistakes (useful for the error analysis in the report):")
    errors.show(15, truncate=70)

    info = cluster_info(spark)
    row = [(now_utc().replace(tzinfo=None), version, snap, tag, n_train, n_test, m["accuracy"], m["f1"],
            m["f1_macro"], train_seconds, info["executors"], json.dumps(params))]
    metrics_schema = ("run_ts TIMESTAMP, model_version STRING, train_snapshot BIGINT, snapshot_tag STRING, "
                      "train_rows BIGINT, test_rows BIGINT, accuracy DOUBLE, f1_weighted DOUBLE, "
                      "f1_macro DOUBLE, train_seconds DOUBLE, executors INT, params STRING")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {MODEL_METRICS} ({metrics_schema}) USING iceberg")
    spark.createDataFrame(row, metrics_schema).writeTo(MODEL_METRICS).append()

    report = {"model_version": version, "train_snapshot": snap, "snapshot_tag": tag, "params": params,
              "train_rows": n_train, "test_rows": n_test, "train_seconds": train_seconds,
              "iterations": iterations, "cluster": info, **ev,
              "errors": [r.asDict() for r in errors.collect()],
              "example": predict_texts(spark, model, ["Apple announces a new artificial intelligence chip."])}
    write_json("classifier_latest.json", report)
    write_json(f"classifier/classifier_{version}.json", report)
    with results_path("classifier", "confusion_matrix.csv").open("w") as f:
        f.write("true/pred," + ",".join(LABELS) + "\n")
        for name, r in zip(LABELS, ev["confusion_matrix"]):
            f.write(name + "," + ",".join(map(str, r)) + "\n")
    print(json.dumps(report["example"], indent=2))
    record_run(spark, "train", seconds=train_seconds, rows=n_train, snapshot_id=snap,
               details={"accuracy": m["accuracy"], "model_version": version})
    spark.stop()


if __name__ == "__main__":
    main()
