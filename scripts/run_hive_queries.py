"""Run every statement in hive/queries.sql against the tables the pipeline registered.

Needs a Hive-enabled config (hive: true), e.g. inside Docker:
    docker compose run --rm app uv run python scripts/run_hive_queries.py
`USE lightsout` in the file is replaced by the database named in the config.
"""
import re
import sys

from lightsout.config import REPO_ROOT, job_args
from lightsout.spark import get_spark

if __name__ == "__main__":
    cfg, _ = job_args(__doc__)
    if not cfg.spark.get("hive"):
        sys.exit("this config has hive: false; use conf/docker.yaml or conf/dataproc.yaml")
    sql = (REPO_ROOT / "hive" / "queries.sql").read_text()
    sql = "\n".join(line for line in sql.splitlines() if not line.lstrip().startswith("--"))
    sql = re.sub(r"\bUSE\s+\w+", f"USE {cfg.spark['database']}", sql)
    spark = get_spark(cfg, "lightsout-hive-queries")
    statements = [s.strip() for s in sql.split(";") if s.strip()]
    for i, stmt in enumerate(statements):
        print(f"\n--- statement {i}: {stmt.splitlines()[0]}")
        spark.sql(stmt).show(10, truncate=False)
    print(f"\nall {len(statements)} statements ran")
    spark.stop()
