"""SparkSession factory + small Spark/Iceberg/HDFS helpers."""
from __future__ import annotations

import os
import shutil
import tempfile
import time
from pathlib import Path

from .config import CATALOG, ICEBERG_VERSION, NAMESPACE, settings

_PKG_DIR = Path(__file__).resolve().parent


def _package_zip() -> str:
    """Zip src/newslens so executors on other laptops can import it
    (functions used in mapInPandas are pickled by reference to this module)."""
    out_dir = Path(tempfile.mkdtemp(prefix="newslens_pkg_"))
    stage = out_dir / "stage"
    shutil.copytree(_PKG_DIR, stage / "newslens",
                    ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
    return shutil.make_archive(str(out_dir / "newslens"), "zip", root_dir=stage)


def get_spark(app: str, *, master: str | None = None, executors: int | None = None,
              conf: dict | None = None, ship_code: bool = True):
    """Create (or reuse) a SparkSession configured for the Iceberg lakehouse.

    executors: in cluster mode, cap the application at N executors
               (spark.cores.max = N * executor cores) -> scaling experiments.
    """
    from pyspark.sql import SparkSession

    s = settings()
    master = master or s.spark_master
    cfg = {
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        f"spark.sql.catalog.{CATALOG}": "org.apache.iceberg.spark.SparkCatalog",
        f"spark.sql.catalog.{CATALOG}.type": "hadoop",
        f"spark.sql.catalog.{CATALOG}.warehouse": s.warehouse,
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.execution.arrow.pyspark.enabled": "true",
        "spark.sql.execution.arrow.maxRecordsPerBatch": "2048",
        "spark.ui.showConsoleProgress": "true",
    }
    if not s.is_cluster:
        # single-laptop mode: pull Iceberg from Maven, keep everything on local disk
        cfg["spark.jars.packages"] = f"org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:{ICEBERG_VERSION}"
        cfg["spark.driver.memory"] = os.environ.get("NEWSLENS_DRIVER_MEMORY", "4g")
        cfg["spark.sql.shuffle.partitions"] = "16"
        cfg["spark.eventLog.enabled"] = "false"
        cfg["spark.driver.host"] = "127.0.0.1"          # robust on laptops switching networks
        cfg["spark.driver.bindAddress"] = "127.0.0.1"
    else:
        cfg["spark.driver.host"] = s.this_host
    if executors and master.startswith("spark://"):
        cfg["spark.cores.max"] = str(executors * s.executor_cores)
        cfg["spark.executor.cores"] = str(s.executor_cores)
        cfg["spark.sql.shuffle.partitions"] = str(max(8, executors * s.executor_cores * 3))
    cfg.update(conf or {})

    builder = SparkSession.builder.appName(f"newslens-{app}").master(master)
    for k, v in cfg.items():
        builder = builder.config(k, v)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    if ship_code and not master.startswith("local"):
        spark.sparkContext.addPyFile(_package_zip())
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{NAMESPACE}")
    return spark


# ------------------------------------------------------------- cluster info
def executor_hosts(spark) -> list[str]:
    """Hosts of registered executors (driver excluded)."""
    sc = spark.sparkContext
    infos = sc._jsc.sc().statusTracker().getExecutorInfos()
    driver_host = sc.getConf().get("spark.driver.host", "")
    hosts = [i.host() for i in infos]
    if sc.master.startswith("local"):
        return ["local"]
    # the driver appears in the list as well; drop exactly one entry for it
    if driver_host in hosts:
        hosts.remove(driver_host)
    return sorted(hosts)


def wait_for_executors(spark, n: int, timeout: float = 90.0) -> list[str]:
    """Block until n executors registered (so timings don't include start-up)."""
    if spark.sparkContext.master.startswith("local"):
        return ["local"]
    t0 = time.time()
    while time.time() - t0 < timeout:
        hosts = executor_hosts(spark)
        if len(hosts) >= n:
            return hosts
        time.sleep(1.0)
    hosts = executor_hosts(spark)
    print(f"[newslens] WARNING: only {len(hosts)}/{n} executors after {timeout:.0f}s: {hosts}")
    return hosts


def cluster_info(spark) -> dict:
    sc = spark.sparkContext
    hosts = executor_hosts(spark)
    return {
        "master": sc.master,
        "app_id": sc.applicationId,
        "default_parallelism": sc.defaultParallelism,
        "executors": 0 if hosts == ["local"] else len(hosts),
        "executor_hosts": hosts,
        "spark_version": spark.version,
    }


def target_partitions(spark, executors: int | None = None, per_core: int = 2) -> int:
    """How many partitions keep every core busy. Small inputs (AG News is ~30 MB,
    Iceberg writes few files) otherwise arrive as 1-2 partitions = 1-2 busy cores."""
    s = settings()
    sc = spark.sparkContext
    if sc.master.startswith("local"):
        cores = sc.defaultParallelism
    else:  # executors may still be registering: use the configured cluster size
        cores = (executors or s.num_workers) * s.executor_cores
    return max(8, cores * per_core)


# ------------------------------------------------------------- iceberg
def table_exists(spark, table: str) -> bool:
    try:
        spark.table(table).schema  # resolves through the Iceberg catalog
        return True
    except Exception:  # AnalysisException: table or view not found
        return False


def current_snapshot(spark, table: str) -> int | None:
    """Snapshot id the table currently points to (correct also after a rollback)."""
    if not table_exists(spark, table):
        return None
    rows = spark.sql(
        f"SELECT snapshot_id FROM {table}.history WHERE is_current_ancestor "
        f"ORDER BY made_current_at DESC LIMIT 1").collect()
    return int(rows[0][0]) if rows else None


def read_snapshot(spark, table: str, snapshot_id: int | None):
    """Time-travel read of an Iceberg table (current state if snapshot_id is None)."""
    if snapshot_id is None:
        return spark.table(table)
    return spark.sql(f"SELECT * FROM {table} VERSION AS OF {int(snapshot_id)}")


# ------------------------------------------------------------- hdfs via JVM
def hadoop_fs(spark, path: str):
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    return p.getFileSystem(spark._jsc.hadoopConfiguration()), p


def hdfs_put(spark, local_file: str | Path, dest: str) -> None:
    fs, dst = hadoop_fs(spark, dest)
    fs.mkdirs(dst.getParent())
    src = spark._jvm.org.apache.hadoop.fs.Path(Path(local_file).resolve().as_uri())
    fs.copyFromLocalFile(False, True, src, dst)


def hdfs_write_text(spark, dest: str, text: str) -> None:
    fs, dst = hadoop_fs(spark, dest)
    out = fs.create(dst, True)
    out.write(bytearray(text.encode("utf-8")))
    out.close()


def hdfs_exists(spark, path: str) -> bool:
    fs, p = hadoop_fs(spark, path)
    return bool(fs.exists(p))


def hdfs_delete(spark, path: str) -> None:
    fs, p = hadoop_fs(spark, path)
    if fs.exists(p):
        fs.delete(p, True)


def block_report(spark, path: str) -> list[dict]:
    """Block -> DataNode placement for every file under `path` (proof of distribution)."""
    fs, root = hadoop_fs(spark, path)
    it = fs.listFiles(root, True)
    rows = []
    while it.hasNext():
        st = it.next()
        name = st.getPath().getName()
        if name.startswith(("_", ".")):
            continue
        for i, b in enumerate(st.getBlockLocations()):
            rows.append({
                "file": st.getPath().toUri().getPath(),
                "block": i,
                "offset_mb": round(b.getOffset() / 2**20, 1),
                "size_mb": round(b.getLength() / 2**20, 1),
                "replication": int(st.getReplication()),
                "hosts": ",".join(sorted(b.getHosts())),
            })
    return rows


def du_bytes(spark, path: str) -> int:
    fs, p = hadoop_fs(spark, path)
    return int(fs.getContentSummary(p).getLength()) if fs.exists(p) else 0
