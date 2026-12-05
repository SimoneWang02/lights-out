"""Run every statement in hive/queries.sql against the tables the pipeline wrote.

With a Hive-enabled config (hive: true: Docker, Dataproc) the queries run against the
metastore, and `USE lightsout` is replaced by the database named in the config:
    docker compose run --rm app uv run python scripts/run_hive_queries.py
With hive: false (conf/local.yaml) the same SQL runs on the Parquet tables under data_root,
each registered as a temporary view named <layer>_<name>:
    uv run python scripts/run_hive_queries.py --conf conf/local.yaml
"""
import re
import time

from lightsout.config import REPO_ROOT, job_args
from lightsout.spark import get_spark, read_table

if __name__ == "__main__":
    cfg, _ = job_args(__doc__)
    hive = cfg.spark.get("hive")
    sql = (REPO_ROOT / "hive" / "queries.sql").read_text()
    sql = "\n".join(line for line in sql.splitlines() if not line.lstrip().startswith("--"))
    sql = re.sub(r"\bUSE\s+\w+", f"USE {cfg.spark['database']}" if hive else "", sql)
    spark = get_spark(cfg, "lightsout-hive-queries")
    if not hive:
        for layer, name in sorted(set(re.findall(r"\b(silver|gold|out)_(\w+)", sql))):
            read_table(cfg, spark, layer, name).createOrReplaceTempView(f"{layer}_{name}")
    statements = [s.strip() for s in sql.split(";") if s.strip()]
    for i, stmt in enumerate(statements):
        print(f"\n--- statement {i}: {stmt.splitlines()[0]}")
        t0 = time.monotonic()
        spark.sql(stmt).show(10, truncate=False)
        print(f"({time.monotonic() - t0:.1f} s)")
    print(f"\nall {len(statements)} statements ran")
    spark.stop()
