# NewsLens — News Classification and Semantic Search on a Distributed Lakehouse

CSS 439 Distributed Big Data Systems · Fall 2026 · Project Topic 3
Team: Nurbay Kengessov, Abdisabyr Ulagat, Toksanbay Dulat

```
AG News CSV ──► HDFS raw zone ──► Spark DataFrames ──► Iceberg tables ──► MLlib + embeddings ──► Streamlit
 (source)       3 DataNodes,       clean · dedup ·      ACID, snapshots,    TF-IDF+LR classifier,    classify,
                replication 3      join · aggregate     time travel,        distributed k-NN         search,
                                                        schema evolution    semantic search          lakehouse UI
└──────────────── runs on a real 3-laptop cluster: HDFS + Spark standalone ─────────────────┘
```

## Cluster topology

| Laptop | Alias | Daemons |
|---|---|---|
| 1 | `nl-master` | HDFS NameNode, DataNode · Spark Master, Worker · History Server · **driver** (`make …`, Streamlit) |
| 2 | `nl-worker1` | HDFS DataNode · Spark Worker |
| 3 | `nl-worker2` | HDFS DataNode · Spark Worker |

Versions (identical on all nodes): Java 11 · Hadoop 3.4.2 · Spark 3.5.8 · Iceberg 1.10.0 (Spark 3.5 runtime) · Python 3.11.
Iceberg uses a **Hadoop catalog** whose warehouse lives on HDFS (`hdfs://nl-master:9000/newslens/warehouse`), so no metastore service is needed.

## Quick start

### A. Real 3-laptop cluster (the graded setup)
Full guide with troubleshooting: **[docs/CLUSTER_SETUP.md](docs/CLUSTER_SETUP.md)** · Windows 10 node: **[docs/WINDOWS10_VM.md](docs/WINDOWS10_VM.md)** · Windows 11 node: **[docs/WINDOWS_WSL.md](docs/WINDOWS_WSL.md)** · Пошагово на русском: **[docs/STEPS_RU.md](docs/STEPS_RU.md)**.
```bash
# on all 3 laptops (same Wi-Fi / hotspot):
cp cluster/cluster.env.example cluster/cluster.env       # put the 3 real IPs in, same file everywhere
./cluster/setup_node.sh nl-master                        # nl-worker1 / nl-worker2 on the other laptops
echo 'source /opt/newslens/env.sh' >> ~/.zshrc && source /opt/newslens/env.sh

# master only, once:
./cluster/format_hdfs.sh
# every laptop (master first):
./cluster/start_node.sh
# master:
make check          # 3 live DataNodes, 3 Spark workers, all ports reachable
make smoke          # shows tasks executed on all 3 laptops
make pipeline       # ingest → process → lakehouse demo → train → embed → search eval → plots
make benchmark      # scaling experiment (x1/x10/x50 × 1/2/3 executors + baselines)
make app            # http://nl-master:8501
```

### B. Single laptop (development, no Hadoop needed)
```bash
uv venv --python 3.11 .venv && source .venv/bin/activate
uv pip install -r requirements-local.txt
export NEWSLENS_MODE=local          # Spark local[*], lakehouse under ./data/lake
make pipeline && make app
```

## Pipeline stages and commands

| # | Stage | Command | Output |
|---|---|---|---|
| 01–02 | Download (MD5-verified) → HDFS raw zone, block-placement report | `make ingest` | `/newslens/raw/ag_news/split=*/` |
| — | ×10 / ×50 corpora generated **by Spark** (deterministic perturbation) | `make scale` | `/newslens/raw/ag_news_x10`, `_x50` |
| 03 | Cleaning, normalisation, source extraction, dedup, leakage anti-join, broadcast join with dimension, aggregates | `make process` | `lake.news.articles`, `lake.news.category_stats` |
| 04 | Iceberg features: snapshots, MERGE INTO, time travel, schema evolution, partition evolution, rollback, metadata tables, compaction | `make lakehouse` | `results/lakehouse_demo.json` |
| 05a | TF-IDF (uni+bigram) + Logistic Regression in Spark MLlib; snapshot pinned with an Iceberg tag | `make train` | model on HDFS, `lake.news.predictions`, `lake.news.model_metrics` |
| 05b | MiniLM embeddings with `mapInPandas` on all executors | `make embed` | `lake.news.embeddings` |
| 05c | Semantic vs keyword search, Precision@5 with distributed k-NN | `make search-eval` | `results/search_eval.json` |
| 06 | Figures | `make plots` | `results/figures/*.png` |
| — | Scaling experiment | `make benchmark` | `results/benchmarks/*`, `lake.news.benchmarks` |
| bonus | Structured Streaming classifier → Iceberg | `make stream-consume` + `make stream-produce` | `lake.news.stream_predictions` |
| app | Streamlit: classify · search · lakehouse · experiments · stream | `make app` | — |

Every stage appends a row (time, rows, executors, executor hosts, Iceberg snapshot id) to
`lake.news.pipeline_runs` — a lineage log that makes any result traceable to the exact data version.

## Where and why distributed computing is used

| Layer | Mechanism | Why it matters here |
|---|---|---|
| HDFS | 128 MB blocks, replication 3 over 3 laptops (`make ingest` prints which laptop holds each block) | survives a laptop going offline; Spark reads blocks in parallel |
| Spark processing | DataFrame transformations run as tasks on partitions across 3 executors; regex cleaning is native JVM (no Python UDF) | ×50 corpus (6.4 M rows) is processed by 12 cores instead of one process |
| Shuffle operations | window dedup, anti-join (train/test leakage), group-by aggregates | classic distributed operators: data is re-partitioned by key across laptops |
| Iceberg | data + metadata files on HDFS; each commit an atomic snapshot | ACID writes from many executors at once, time travel, safe concurrent readers (app) |
| MLlib | HashingTF/IDF per partition; L-BFGS gradients aggregated with treeAggregate | training time drops as executors are added |
| Embeddings | `mapInPandas`, model loaded once per Python worker | heaviest CPU stage → strongest speed-up; `rows_per_worker_host` proves work split across laptops |
| Search evaluation | query matrix broadcast, per-partition top-k, global top-k with window function | k-NN over the whole corpus without collecting it to one machine |

## Project requirements → evidence

| Syllabus task (weight) | Where |
|---|---|
| 1. Proposal & architecture (10%) | `NewsLens_Project_Documentation.pdf`, this README |
| 2. Storage & ingestion (15%) | `ingest.py`, HDFS block report, `_manifest.json`, `make hdfs-report` |
| 3. Spark processing (25%) | `process.py` (cleaning, filtering, joins, aggregations), data-quality funnel |
| 4. Lakehouse, ≥2 Iceberg features (15%) | `lakehouse.py` — 7 features, `results/lakehouse_demo.json`, app tab |
| 5. AI component (15%) | `train.py`, `embed.py`, `search.py` |
| 6. Analysis & evaluation (10%) | `benchmark.py`, `report_plots.py`, `results/figures` |
| 7. Report, presentation, live demo (10%) | `docs/DEMO_SCRIPT.md` |

## Repository layout
```
cluster/            install + config templates + start/stop/check scripts for the 3 laptops
src/newslens/       pipeline package (config, spark, text, ingest, process, lakehouse,
                    train, embed, search, stream, benchmark, report_plots, smoke)
app/                Streamlit UI
tests/              unit tests (pure Python; Java-vs-Python regex parity was also verified)
docs/               cluster setup guide, demo script
results/            JSON reports, benchmark logs, figures (generated)
```

`make test` runs the unit tests (no Spark needed).
