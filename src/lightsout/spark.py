"""SparkSession construction and table read/write helpers.

Timestamps: both source datasets record New York wall-clock time with no zone. We set the
session time zone to UTC and never convert, so every timestamp in every table is "NYC wall
clock". Sunrise and sunset are converted to the same convention in sun.py. This avoids
Spark shifting or rejecting times around daylight-saving changes.
"""
from __future__ import annotations

import os
import re
import shutil
import socket
import subprocess
import time
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from .config import Config

_LOCAL_JDK = Path.home() / ".local" / "jdk" / "current"
SUPPORTED_JAVA = (8, 11, 17)  # Spark 3.5; on 21 Arrow fails with "sun.misc.Unsafe ... not available"


def java_major(version_output: str) -> int:
    """Major version from `java -version` output: '"17.0.21"' -> 17, '"1.8.0_392"' -> 8."""
    m = re.search(r'version "(\d+)(?:\.(\d+))?', version_output)
    if not m:
        raise RuntimeError(f"cannot read the Java version from: {version_output.strip()!r}")
    major = int(m.group(1))
    return int(m.group(2)) if major == 1 else major


def check_java() -> None:
    """Fail fast if the java Spark is about to launch is not a supported version."""
    # same lookup as pyspark's spark-class: $JAVA_HOME/bin/java, else java on PATH
    home = os.environ.get("JAVA_HOME")
    java = str(Path(home) / "bin" / "java") if home else shutil.which("java")
    hint = "Install Java 17 and set JAVA_HOME to it (or unpack a JDK 17 at ~/.local/jdk/current)."
    if not java or not Path(java).exists():
        raise RuntimeError(f"No Java runtime found. {hint}")
    out = subprocess.run([java, "-version"], capture_output=True, text=True).stderr
    major = java_major(out)
    if major not in SUPPORTED_JAVA:
        raise RuntimeError(
            f"Spark 3.5 needs Java 17 (8 or 11 also work), but {java} is Java {major}. {hint}"
        )


def get_spark(cfg: Config, app: str = "lightsout") -> SparkSession:
    if "JAVA_HOME" not in os.environ and _LOCAL_JDK.exists():
        os.environ["JAVA_HOME"] = str(_LOCAL_JDK)
    if "PYSPARK_GATEWAY_PORT" not in os.environ:  # set by spark-submit: the JVM is already running
        check_java()
    # Python must agree with the session time zone, or collect() shifts timestamps
    os.environ["TZ"] = "UTC"
    time.tzset()

    s = cfg.spark
    b = SparkSession.builder.appName(app)
    if s.get("master"):
        b = b.master(s["master"])
    if s.get("driver_memory"):
        b = b.config("spark.driver.memory", s["driver_memory"])
    if s.get("executor_memory"):
        b = b.config("spark.executor.memory", s["executor_memory"])
    master = str(s.get("master") or "")
    if master.startswith("spark://"):  # executors in other containers dial back by IP, not hostname
        b = b.config("spark.driver.host", socket.gethostbyname(socket.gethostname()))
    b = (
        b.config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(s.get("shuffle_partitions", 200)))
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.ui.showConsoleProgress", "false")
    )
    if not cfg.is_remote:
        b = b.config("spark.sql.warehouse.dir", cfg.path("warehouse"))
        b = b.config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC")
        b = b.config("spark.executor.extraJavaOptions", "-Duser.timezone=UTC")
        # local runs don't need the Spark UI; on a cluster it shows tasks per executor
        if master.startswith("local"):
            b = b.config("spark.ui.enabled", "false")
    if s.get("hive"):
        b = b.enableHiveSupport()
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    if s.get("hive"):
        # inside our data root: on a shared cluster the default Hive warehouse may not be writable
        db = s["database"]
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {db} LOCATION '{cfg.path('warehouse')}/{db}.db'")
    return spark


def write_table(cfg: Config, df: DataFrame, layer: str, name: str, partition_by=None) -> str:
    """Write a table as Parquet; on Hive-enabled configs also register it as <db>.<layer>_<name>."""
    path = cfg.path(layer, name)
    w = df.write.mode("overwrite")
    if partition_by:
        w = w.partitionBy(*partition_by)
    if cfg.spark.get("hive"):
        w.option("path", path).saveAsTable(f"{cfg.spark['database']}.{layer}_{name}")
    else:
        w.parquet(path)
    return path


def read_table(cfg: Config, spark: SparkSession, layer: str, name: str) -> DataFrame:
    return spark.read.parquet(cfg.path(layer, name))


def write_pandas(cfg: Config, spark: SparkSession, pdf, name: str) -> str:
    """Save a small result table (pandas) to the ``out`` layer."""
    return write_table(cfg, spark.createDataFrame(pdf).coalesce(1), "out", name)


def read_pandas(cfg: Config, spark: SparkSession, name: str):
    return read_table(cfg, spark, "out", name).toPandas()
