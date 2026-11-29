"""Distributed smoke test: proves tasks really run on all three laptops,
that every node has a compatible Python, and that Iceberg on HDFS works.

    python -m newslens.smoke
"""
from __future__ import annotations

import socket
import sys
import time


def _probe(_):
    import os
    import platform
    import pyarrow  # noqa: F401  (executor env must have it for mapInPandas)
    t0 = time.perf_counter()
    s = sum(i * i for i in range(2_000_000))       # a little CPU work per task
    return (os.environ.get("SPARK_LOCAL_HOSTNAME") or socket.gethostname(),
            platform.python_version(), platform.system(), round(time.perf_counter() - t0, 3), s % 7)


def main():
    from .config import CATALOG, NAMESPACE, settings
    from .spark import cluster_info, get_spark, wait_for_executors
    s = settings()
    spark = get_spark("smoke")
    hosts = wait_for_executors(spark, s.num_workers if s.is_cluster else 0, timeout=60)
    print("cluster:", cluster_info(spark))
    n = max(12, spark.sparkContext.defaultParallelism * 2)
    res = spark.sparkContext.parallelize(range(n), n).map(_probe).collect()
    by_host = {}
    for host, py, osname, sec, _ in res:
        by_host.setdefault((host, py, osname), []).append(sec)
    print(f"\n{n} tasks executed on:")
    for (host, py, osname), secs in sorted(by_host.items()):
        print(f"  {host:14} python {py:8} {osname:8} tasks={len(secs):3}  avg {sum(secs) / len(secs):.3f}s")
    driver_py = sys.version.split()[0]
    pys = {py for (_, py, _) in by_host}
    if any(p.rsplit(".", 1)[0] != driver_py.rsplit(".", 1)[0] for p in pys):
        raise SystemExit(f"Python minor version mismatch: driver {driver_py}, executors {pys}")

    t = f"{CATALOG}.{NAMESPACE}.smoke_test"
    spark.range(100_000).selectExpr("id", "id % 3 AS k").writeTo(t).using("iceberg").createOrReplace()
    cnt = spark.table(t).count()
    spark.sql(f"DROP TABLE {t} PURGE")
    print(f"\nIceberg write/read on {s.warehouse}: {cnt} rows OK")
    if s.is_cluster and len({h for (h, _, _) in by_host}) < s.num_workers:
        print(f"WARNING: tasks ran on {len(by_host)} host(s) only; expected {s.num_workers}. Executors: {hosts}")
    spark.stop()


if __name__ == "__main__":
    main()
