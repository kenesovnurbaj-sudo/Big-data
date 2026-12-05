"""Stage 06 (online path): NewsLens web app.

    make app      # = PYTHONPATH=src streamlit run app/streamlit_app.py

Loads the trained PipelineModel from HDFS and the article vectors from Iceberg.
A small local Spark driver (default local[2]) is used for low-latency single
queries; storage stays on the distributed HDFS/Iceberg layer.
"""
from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

import pandas as pd  # noqa: E402
import streamlit as st  # noqa: E402

from newslens.config import (ARTICLES, EMBEDDINGS, MODEL_METRICS, PIPELINE_RUNS,  # noqa: E402
                             PREDICTIONS, RESULTS_DIR, STREAM_PREDICTIONS, settings)
from newslens.text import LABELS  # noqa: E402

st.set_page_config(page_title="NewsLens", layout="wide")


@st.cache_resource(show_spinner="Starting Spark driver and connecting to the lakehouse…")
def spark_session():
    from newslens.spark import get_spark
    return get_spark("app", master=os.environ.get("NEWSLENS_APP_MASTER", "local[2]"), ship_code=False,
                     conf={"spark.ui.showConsoleProgress": "false", "spark.sql.shuffle.partitions": "4"})


@st.cache_resource(show_spinner="Loading classifier from HDFS…")
def classifier():
    from newslens.train import load_model
    return load_model(spark_session())


@st.cache_resource(show_spinner="Loading article vectors from Iceberg…")
def search_index():
    from newslens.search import SearchIndex
    return SearchIndex(spark_session())


def sql(q: str) -> pd.DataFrame:
    return spark_session().sql(q).toPandas()


def exists(table: str) -> bool:
    from newslens.spark import table_exists
    return table_exists(spark_session(), table)


s = settings()
st.title("NewsLens")
st.caption(f"News classification & semantic search on a distributed lakehouse · mode **{s.mode}** · "
           f"warehouse `{s.warehouse}`")

tab_cls, tab_search, tab_lake, tab_exp, tab_stream = st.tabs(
    ["Classify", "Semantic search", "Lakehouse (Iceberg)", "Experiments", "Live stream"])

# ---------------------------------------------------------------- classify
with tab_cls:
    st.subheader("One sentence in, one topic out")
    EXAMPLES = {
        "Sports": "Messi scores twice as Barcelona beat Real Madrid in the final",
        "World": "UN leaders meet in Geneva to discuss the ceasefire and humanitarian aid",
        "Business": "Oil prices fall as investors worry about slowing demand and higher interest rates",
        "Sci/Tech": "Apple announces a new artificial intelligence chip for its laptops",
    }
    st.session_state.setdefault("cls_text", EXAMPLES["Sci/Tech"])
    def _set_example(t):
        st.session_state["cls_text"] = t
    st.caption("Try an example (the model is trained on full headlines, not single words):")
    for col, (name, ex) in zip(st.columns(len(EXAMPLES)), EXAMPLES.items()):
        col.button(name, on_click=_set_example, args=(ex,), key=f"ex_{name}")
    text = st.text_area("News text", key="cls_text", height=90)
    if st.button("Classify", type="primary") and text.strip():
        from newslens.train import predict_texts
        t0 = time.perf_counter()
        res = predict_texts(spark_session(), classifier(), [text])[0]
        ms = (time.perf_counter() - t0) * 1000
        c1, c2 = st.columns([1, 2])
        c1.metric("Predicted topic", res["category"], f"{max(res['probabilities'].values()):.0%} confidence",
                  delta_color="off")
        c1.caption(f"latency {ms:.0f} ms (Spark ML pipeline)")
        probs = pd.DataFrame({"topic": LABELS, "probability": [res["probabilities"][c] for c in LABELS]})
        c2.bar_chart(probs, x="topic", y="probability", height=220)
        c2.dataframe(probs.style.format({"probability": "{:.3f}"}), hide_index=True)

# ---------------------------------------------------------------- search
with tab_search:
    st.subheader("Search by meaning, not by exact words")
    c1, c2 = st.columns([4, 1])
    query = c1.text_input("Query", "AI chip")
    k = c2.slider("Top-k", 3, 15, 5)
    if query.strip():
        idx = search_index()
        sem, sem_ms = idx.semantic(query, k)
        kw, kw_ms = idx.keyword(query, k)
        st.caption(f"index: {idx.E.shape[0]:,} articles × {idx.E.shape[1]} dims · {idx.source} · backend {idx.backend}")
        left, right = st.columns(2)
        for col, name, res, ms in ((left, "Semantic (cosine similarity)", sem, sem_ms),
                                   (right, "Keyword (exact match, AND)", kw, kw_ms)):
            col.markdown(f"**{name}** · {ms:.0f} ms")
            if not res:
                col.warning("No results — none of the articles contains all query words.")
            for r in res:
                col.markdown(f"`{r['score']:.3f}` **{r['title']}**  \n"
                             f"<span style='color:#666'>{r['category']} · {r['text'][:180]}…</span>",
                             unsafe_allow_html=True)

# ---------------------------------------------------------------- lakehouse
with tab_lake:
    st.subheader("Iceberg tables on HDFS")
    tables = [t for t in (ARTICLES, EMBEDDINGS, PREDICTIONS, MODEL_METRICS, PIPELINE_RUNS, STREAM_PREDICTIONS)
              if exists(t)]
    if not tables:
        st.info("No tables yet — run `make pipeline`.")
    else:
        t = st.selectbox("Table", tables)
        snaps = sql(f"""SELECT committed_at, snapshot_id, operation,
                               summary['added-records'] AS added, summary['total-records'] AS total
                        FROM {t}.snapshots ORDER BY committed_at DESC""")
        c1, c2 = st.columns([3, 2])
        c1.markdown("**Snapshot log** (every commit is immutable)")
        c1.dataframe(snaps, hide_index=True)
        with c2:
            st.markdown("**Time travel**")
            sid = st.selectbox("Snapshot", snaps["snapshot_id"].tolist())
            then = sql(f"SELECT count(*) AS n FROM {t} VERSION AS OF {sid}")["n"][0]
            now = sql(f"SELECT count(*) AS n FROM {t}")["n"][0]
            st.metric("Rows at selected snapshot", f"{then:,}", f"{now - then:+,} vs current", delta_color="off")
            if t == ARTICLES:
                st.markdown("**Partitions**")
                st.dataframe(sql(f"SELECT partition, record_count, file_count FROM {t}.partitions "
                                 f"ORDER BY record_count DESC"), hide_index=True)
        if exists(PIPELINE_RUNS):
            st.markdown("**Pipeline lineage** (`lake.news.pipeline_runs`)")
            st.dataframe(sql(f"SELECT run_ts, stage, scale, rows, round(seconds,2) AS seconds, executors, "
                             f"executor_hosts, snapshot_id FROM {PIPELINE_RUNS} ORDER BY run_ts DESC LIMIT 30"),
                         hide_index=True)

# ---------------------------------------------------------------- experiments
with tab_exp:
    st.subheader("Evidence: model quality and distributed performance")
    rep = RESULTS_DIR / "classifier_latest.json"
    if rep.exists():
        r = json.loads(rep.read_text())
        m = r["metrics"]
        c = st.columns(4)
        c[0].metric("Test accuracy", f"{m['accuracy']:.2%}", "target ≥ 90%", delta_color="off")
        c[1].metric("Macro F1", f"{m['f1_macro']:.3f}")
        c[2].metric("Train time", f"{r['train_seconds']:.0f} s")
        c[3].metric("Executors", r["cluster"]["executors"])
    se = RESULTS_DIR / "search_eval.json"
    if se.exists():
        r = json.loads(se.read_text())
        c = st.columns(3)
        c[0].metric(f"Semantic P@{r['k']}", f"{r['semantic']['p_at_k']:.3f}")
        c[1].metric(f"Keyword AND P@{r['k']}", f"{r['keyword_and']['p_at_k']:.3f}")
        c[2].metric("Keyword zero-result rate", f"{r['keyword_and']['zero_result_rate']:.0%}")
    summ = RESULTS_DIR / "benchmarks" / "summary.csv"
    if summ.exists():
        st.markdown("**Scaling experiment** (median of repeats)")
        st.dataframe(pd.read_csv(summ), hide_index=True)
    figs = sorted((RESULTS_DIR / "figures").glob("*.png")) if (RESULTS_DIR / "figures").exists() else []
    for i in range(0, len(figs), 2):
        cols = st.columns(2)
        for col, f in zip(cols, figs[i:i + 2]):
            col.image(str(f), caption=f.stem.replace("_", " "))
    if not (rep.exists() or figs):
        st.info("Run `make pipeline`, `make benchmark` and `make plots` to populate this page.")

# ---------------------------------------------------------------- stream
with tab_stream:
    st.subheader("Unlabeled stream → classified in micro-batches")
    st.caption("Start `make stream-consume` and `make stream-produce` in two terminals, then refresh.")
    st.button("Refresh")  # any click reruns the script and re-reads the table
    if exists(STREAM_PREDICTIONS):
        agg = sql(f"""SELECT predicted_category, count(*) AS articles,
                             round(avg(CAST(predicted_category = true_category AS INT)), 3) AS accuracy
                      FROM {STREAM_PREDICTIONS} GROUP BY predicted_category ORDER BY articles DESC""")
        c1, c2 = st.columns([1, 2])
        c1.dataframe(agg, hide_index=True)
        c2.dataframe(sql(f"SELECT processed_at, predicted_category, round(confidence,3) AS conf, title "
                         f"FROM {STREAM_PREDICTIONS} ORDER BY processed_at DESC LIMIT 15"),
                     hide_index=True)
    else:
        st.info("No stream output yet.")
