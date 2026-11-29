"""Timing, logging and run-tracking helpers."""
from __future__ import annotations

import json
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone

from .config import PIPELINE_RUNS, results_path


def log(msg: str) -> None:
    print(f"[newslens {datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def banner(title: str) -> None:
    line = "=" * 78
    print(f"\n{line}\n  {title}\n{line}", flush=True)


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def new_run_id(prefix: str = "run") -> str:
    return f"{prefix}_{now_utc().strftime('%Y%m%dT%H%M%S')}_{uuid.uuid4().hex[:6]}"


class Timer:
    def __init__(self):
        self.seconds = {}

    @contextmanager
    def __call__(self, name: str):
        t0 = time.perf_counter()
        yield
        self.seconds[name] = round(time.perf_counter() - t0, 3)
        log(f"{name}: {self.seconds[name]:.2f}s")


def write_json(name: str, obj) -> str:
    p = results_path(name)
    p.write_text(json.dumps(obj, indent=2, default=str))
    return str(p)


def append_jsonl(name: str, obj) -> str:
    p = results_path(name)
    with p.open("a") as f:
        f.write(json.dumps(obj, default=str) + "\n")
    return str(p)


def record_run(spark, stage: str, *, seconds: float, rows: int | None = None,
               snapshot_id: int | None = None, scale: int = 1, details: dict | None = None) -> None:
    """Append one row to the lineage table lake.news.pipeline_runs."""
    from .spark import cluster_info
    info = cluster_info(spark)
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {PIPELINE_RUNS} (
          run_ts TIMESTAMP, stage STRING, scale INT, rows BIGINT, seconds DOUBLE,
          executors INT, executor_hosts STRING, app_id STRING, snapshot_id BIGINT, details STRING)
        USING iceberg TBLPROPERTIES ('format-version'='2')""")
    row = [(now_utc().replace(tzinfo=None), stage, int(scale), rows, float(seconds),
            int(info["executors"]), ",".join(info["executor_hosts"]), info["app_id"],
            snapshot_id, json.dumps(details or {}, default=str))]
    schema = ("run_ts TIMESTAMP, stage STRING, scale INT, rows BIGINT, seconds DOUBLE, executors INT, "
              "executor_hosts STRING, app_id STRING, snapshot_id BIGINT, details STRING")
    spark.createDataFrame(row, schema).writeTo(PIPELINE_RUNS).append()
