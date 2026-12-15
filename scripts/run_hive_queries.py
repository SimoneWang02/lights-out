"""Run the queries in hive/*.sql, in file order, against the tables the pipeline wrote.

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


def statements(path, use: str) -> list[str]:
    """The SQL statements in one file, without comment lines, with `USE x` set to `use`."""
    sql = "\n".join(line for line in path.read_text().splitlines() if not line.lstrip().startswith("--"))
    sql = re.sub(r"\bUSE\s+\w+", use, sql)
    return [s.strip() for s in sql.split(";") if s.strip()]


if __name__ == "__main__":
    cfg, _ = job_args(__doc__)
    hive = cfg.spark.get("hive")
    use = f"USE {cfg.spark['database']}" if hive else ""
    files = sorted((REPO_ROOT / "hive").glob("*.sql"))
    queries = {f.name: statements(f, use) for f in files}
    spark = get_spark(cfg, "lightsout-hive-queries")
    if not hive:
        tables = {t for stmts in queries.values() for s in stmts for t in re.findall(r"\b(silver|gold|out)_(\w+)", s)}
        for layer, name in sorted(tables):
            read_table(cfg, spark, layer, name).createOrReplaceTempView(f"{layer}_{name}")
    for name, stmts in queries.items():
        print(f"\n--- {name}")
        t0 = time.monotonic()
        for s in stmts:
            df = spark.sql(s)
            if not s.upper().startswith("USE"):
                df.show(10, truncate=False)
        print(f"({time.monotonic() - t0:.1f} s)")
    print(f"\nall {len(queries)} queries ran")
    spark.stop()
