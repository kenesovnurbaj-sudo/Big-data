"""Central configuration. Everything is driven by environment variables written
by cluster/setup_node.sh into /opt/newslens/env.sh, with sane defaults for the
single-laptop development mode (NEWSLENS_MODE=local)."""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

REPO_DIR = Path(__file__).resolve().parents[2]
RESULTS_DIR = Path(os.environ.get("NEWSLENS_RESULTS", REPO_DIR / "results"))
DOWNLOAD_DIR = Path(os.environ.get("NEWSLENS_DOWNLOADS", REPO_DIR / "data" / "download"))

ICEBERG_VERSION = os.environ.get("ICEBERG_VERSION", "1.10.0")
EMBEDDING_MODEL = os.environ.get("NEWSLENS_EMBED_MODEL", "sentence-transformers/all-MiniLM-L6-v2")

CATALOG = "lake"
NAMESPACE = "news"


def _t(name: str) -> str:
    return f"{CATALOG}.{NAMESPACE}.{name}"


# Iceberg tables (medallion layout: raw files in HDFS -> silver -> gold)
ARTICLES = _t("articles")              # silver: cleaned, deduplicated articles
CATEGORIES = _t("categories")          # dimension table (joined in processing)
CATEGORY_STATS = _t("category_stats")  # gold: aggregates per split/category
PREDICTIONS = _t("predictions")        # gold: classifier output on test/incoming
EMBEDDINGS = _t("embeddings")          # gold: dense vectors for semantic search
MODEL_METRICS = _t("model_metrics")    # experiment tracking
PIPELINE_RUNS = _t("pipeline_runs")    # lineage / timing of every stage
BENCHMARKS = _t("benchmarks")          # scaling experiment results
STREAM_PREDICTIONS = _t("stream_predictions")


@dataclass(frozen=True)
class Settings:
    mode: str = field(default_factory=lambda: os.environ.get("NEWSLENS_MODE", "local"))
    master_host: str = field(default_factory=lambda: os.environ.get("NEWSLENS_MASTER_HOST", "nl-master"))
    this_host: str = field(default_factory=lambda: os.environ.get("NEWSLENS_THIS_HOST", "localhost"))
    executor_cores: int = field(default_factory=lambda: int(os.environ.get("NEWSLENS_EXECUTOR_CORES", "4")))
    num_workers: int = field(default_factory=lambda: int(os.environ.get("NEWSLENS_NUM_WORKERS", "3")))

    @property
    def is_cluster(self) -> bool:
        return self.mode == "cluster"

    @property
    def fs_root(self) -> str:
        if self.is_cluster:
            return f"hdfs://{self.master_host}:9000"
        return (REPO_DIR / "data" / "lake").as_uri()

    @property
    def spark_master(self) -> str:
        if self.is_cluster:
            return os.environ.get("NEWSLENS_SPARK_MASTER", f"spark://{self.master_host}:7077")
        # 4 cores = the same as one cluster executor (and fits an 8 GB laptop)
        return os.environ.get("NEWSLENS_SPARK_MASTER", "local[4]")

    @property
    def base(self) -> str:
        return f"{self.fs_root}/newslens"

    @property
    def warehouse(self) -> str:
        return f"{self.base}/warehouse"

    def raw_path(self, scale: int = 1) -> str:
        return f"{self.base}/raw/ag_news" if scale == 1 else f"{self.base}/raw/ag_news_x{scale}"

    @property
    def models_dir(self) -> str:
        return f"{self.base}/models"

    def model_path(self, name: str = "tfidf_lr", version: str = "latest") -> str:
        return f"{self.models_dir}/{name}/{version}"

    @property
    def stream_landing(self) -> str:
        return f"{self.base}/stream/landing"

    @property
    def stream_checkpoint(self) -> str:
        return f"{self.base}/stream/checkpoints/classify"

    @property
    def total_cluster_cores(self) -> int:
        return self.executor_cores * self.num_workers


def settings() -> Settings:
    return Settings()


def results_path(*parts: str) -> Path:
    p = RESULTS_DIR.joinpath(*parts)
    p.parent.mkdir(parents=True, exist_ok=True)
    return p
