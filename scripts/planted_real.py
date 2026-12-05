"""Planted effect on the real data: does the main estimate move when an effect is added?

Duplicates a random half of the night pedestrian crashes that fall in outage cell-nights
(main definition: closed-date window, 7-cell footprint, dark complaints), which multiplies
the night outage crash count by about 1.5, then reruns the main estimate. The night rate
ratio is linear in that count and the day ratio is untouched, so the expected result is
the real estimate times the realised multiplier (the duplicated share is
random, about 1.5). Writes <reports>/tables/02_planted_real.csv.

    uv run python scripts/planted_real.py --conf conf/local.yaml
"""
import pandas as pd
from pyspark.sql import functions as F

from lightsout import effect
from lightsout.config import REPO_ROOT, job_args
from lightsout.spark import get_spark, read_table

if __name__ == "__main__":
    cfg, _ = job_args(__doc__)
    spark = get_spark(cfg, "lightsout-planted-real")
    crashes = read_table(cfg, spark, "gold", "crashes")
    exposure = read_table(cfg, spark, "gold", "exposure")
    periods = read_table(cfg, spark, "gold", "periods")
    main = effect.GRID[0]
    outage = (
        exposure.filter((F.col("spec") == main.spec) & (F.col("geo") == main.geo)
                        & (F.col("kind") == main.kind) & (F.col("period") == "night"))
        .select("cell", F.col("date").alias("period_date"))
    )
    exposed = crashes.filter("is_ped and period = 'night'").join(outage, ["cell", "period_date"], "left_semi")
    # shortcut: F.rand(seed) depends on the partition layout, so the drawn half (and the last digit) can vary by cluster
    extra = exposed.filter(F.rand(seed=3) < 0.5).withColumn("collision_id", F.concat(F.lit("dup_"), "collision_id"))
    planted = crashes.unionByName(extra)

    rows = []
    for label, c in (("Real data", crashes), ("Half of outage night crashes duplicated", planted)):
        r = effect.run_one(cfg, spark, main, c, exposure, periods)
        rows.append({"label": label, "ratio": r["ratio"], "ratio_lo": r["ratio_lo"], "ratio_hi": r["ratio_hi"],
                     "night_crashes_outage": r["night_crashes_outage"]})
    out = pd.DataFrame(rows)
    out["expected"] = [float("nan"), out["ratio"].iloc[0] * out["night_crashes_outage"].iloc[1] / out["night_crashes_outage"].iloc[0]]
    path = REPO_ROOT / cfg.raw.get("reports_dir", "reports") / "tables" / "02_planted_real.csv"
    path.parent.mkdir(parents=True, exist_ok=True)
    out.to_csv(path, index=False)
    print(out.to_string(index=False))
    print(path)
    spark.stop()
