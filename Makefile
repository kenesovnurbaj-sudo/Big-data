# NewsLens — one command per pipeline stage. Run on the MASTER laptop
# (after `source /opt/newslens/env.sh`), or anywhere with NEWSLENS_MODE=local.
PY      ?= python
RUN      = PYTHONPATH=src $(PY) -m
SCALES  ?= 10 50

.PHONY: help check smoke ingest scale process lakehouse train embed search-eval query \
        pipeline benchmark benchmark-quick pandas-baseline plots app stream-produce stream-consume \
        test hdfs-report clean-results

help:
	@grep -E '^[a-z-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-16s\033[0m %s\n",$$1,$$2}'

check: ## cluster health (DataNodes, Spark workers, ports)
	./cluster/check_cluster.sh

smoke: ## distributed smoke test: which laptop ran which task
	$(RUN) newslens.smoke

ingest: ## 01-02 download AG News -> HDFS raw zone (+ block placement report)
	$(RUN) newslens.ingest

scale: ## build x10 / x50 corpora with Spark (SCALES="10 50")
	$(RUN) newslens.ingest --skip-download --scale $(SCALES)

process: ## 03-04 Spark cleaning/dedup/join -> Iceberg lake.news.articles
	$(RUN) newslens.process

lakehouse: ## 04 Iceberg features: MERGE, time travel, schema/partition evolution, rollback
	$(RUN) newslens.lakehouse --compact

train: ## 05a TF-IDF + Logistic Regression (Spark MLlib)
	$(RUN) newslens.train

embed: ## 05b distributed MiniLM embeddings (mapInPandas) -> Iceberg
	$(RUN) newslens.embed

search-eval: ## 05c Precision@5 semantic vs keyword (distributed k-NN)
	$(RUN) newslens.search eval

query: ## ad-hoc search, e.g. make query Q="AI chip"
	$(RUN) newslens.search query $(Q)

pipeline: ingest process lakehouse train embed search-eval plots ## full batch path (stages 01-06)
	@echo "pipeline finished — results in ./results, app: make app"

benchmark: scale ## scaling experiment x1/x10/x50 × 1/2/3 executors (~1-2 h)
	$(RUN) newslens.benchmark grid
	$(RUN) newslens.benchmark pandas-baseline --scales 1 10
	$(RUN) newslens.report_plots

benchmark-quick: ## shorter experiment (x1/x10, 1 repeat)
	$(RUN) newslens.ingest --skip-download --scale 10
	$(RUN) newslens.benchmark grid --quick
	$(RUN) newslens.benchmark pandas-baseline --scales 1
	$(RUN) newslens.report_plots

pandas-baseline: ## single-process pandas baseline
	$(RUN) newslens.benchmark pandas-baseline --scales 1 10

plots: ## 06 figures -> results/figures
	$(RUN) newslens.report_plots

app: ## Streamlit UI (classification, search, lakehouse, experiments, stream)
	PYTHONPATH=src $(PY) -m streamlit run app/streamlit_app.py --server.address 0.0.0.0

stream-consume: ## bonus: Structured Streaming classifier -> Iceberg
	$(RUN) newslens.stream consume

stream-produce: ## bonus: drop micro-batches of articles into HDFS
	$(RUN) newslens.stream produce --batches 20 --size 50 --interval 3

hdfs-report: ## show files, replication and block locations in HDFS
	hdfs dfs -du -h /newslens
	hdfs fsck /newslens/raw -files -blocks -locations | grep -E "^/|blk_" | head -40

test: ## unit tests (no Spark needed)
	PYTHONPATH=src $(PY) -m pytest -q tests

clean-results: ## delete local results (HDFS/Iceberg untouched)
	rm -rf results/*
