"""Data profile of the two sources: raw CSVs and silver tables -> <data_root>/profile/*.csv and
reports/figures/profile_*.png.

Adds to the stage-2 quality table (out/quality): a data dictionary of the silver columns,
counts and missing coordinates by year and by borough, complaint descriptors with the group
clean.py assigns, and the distribution of crash minutes and complaint hours.

    uv run python scripts/profile_data.py --conf conf/local.yaml
"""
from __future__ import annotations

import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402
from pyspark.sql import DataFrame  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from lightsout import clean  # noqa: E402
from lightsout.config import REPO_ROOT, job_args  # noqa: E402
from lightsout.spark import get_spark, read_table  # noqa: E402

FIG_DIR = REPO_ROOT / "reports" / "figures"

# reference palette (dataviz skill): categorical slots 1-3, text inks, recessive grid
BLUE, ORANGE, AQUA = "#257de0", "#f47230", "#00b894"
INK, INK_2, GRID, MISSING = "#191919", "#666666", "#e5e5e5", "#b3b3b3"
GROUP_COLOR = {"dark": BLUE, "placebo": ORANGE, "other": AQUA}

plt.rcParams.update({
    "font.size": 9, "axes.titlesize": 10, "axes.titleweight": "bold", "axes.titlelocation": "left",
    "axes.edgecolor": MISSING, "axes.labelcolor": INK_2, "text.color": INK,
    "xtick.color": INK_2, "ytick.color": INK_2, "axes.spines.top": False, "axes.spines.right": False,
    "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.6, "axes.axisbelow": True,
    "legend.frameon": False, "savefig.dpi": 150, "savefig.bbox": "tight",
})


def blank(c: str):
    """Null, or a string that is empty after trimming."""
    col = F.col(c)
    return col.isNull() | (F.trim(col.cast("string")) == "")


# ---------------------------------------------------------------- tables

def dictionary(name: str, df: DataFrame) -> pd.DataFrame:
    n = df.count()
    rows = []
    for field in df.schema.fields:
        c = field.name
        g = df.filter(~blank(c)).groupBy(c).count().cache()
        distinct = g.count()
        top = g.orderBy(F.desc("count"), F.asc(c)).first()
        n_blank = df.filter(blank(c)).count()
        g.unpersist()
        rows.append({
            "dataset": name, "column": c, "type": field.dataType.simpleString(),
            "null_share": n_blank / n, "distinct": distinct,
            "example": "" if top is None else str(top[c]),
            "example_count": 0 if top is None else top["count"],
        })
    return pd.DataFrame(rows)


def raw_rows_per_year(spark, cfg, name: str, complaints: bool) -> pd.DataFrame:
    """Rows per yearly raw file (the files are split by crash or created year)."""
    raw = clean.normalize_columns(clean._read_csv(spark, cfg.path("raw", name), multiline=True))
    if complaints:
        raw = raw.filter(F.col("complaint_type") == clean.COMPLAINT_TYPE)
    year = F.regexp_extract(F.input_file_name(), r"_(\d{4})\.csv$", 1).cast("int")
    return raw.groupBy(year.alias("year")).agg(F.count("*").alias("raw_rows")).toPandas()


def by_year(df: DataFrame, date_col, raw: pd.DataFrame, dataset: str) -> pd.DataFrame:
    p = (
        df.groupBy(F.year(date_col).alias("year"))
        .agg(F.count("*").alias("silver_rows"), F.sum((~F.col("coord_ok")).cast("int")).alias("no_coords"))
        .toPandas()
    )
    p = raw.merge(p, on="year", how="outer").fillna(0).sort_values("year")
    p["no_coords_share"] = p["no_coords"] / p["silver_rows"]
    p.insert(0, "dataset", dataset)
    return p.astype({"year": int, "raw_rows": int, "silver_rows": int, "no_coords": int})


def by_borough(df: DataFrame, dataset: str) -> pd.DataFrame:
    boro = F.when(blank("borough"), F.lit("(blank)")).otherwise(F.col("borough"))
    p = (
        df.groupBy(boro.alias("borough"))
        .agg(F.count("*").alias("rows"), F.sum((~F.col("coord_ok")).cast("int")).alias("no_coords"))
        .toPandas()
    )
    total = pd.DataFrame([{"borough": "ALL", "rows": p["rows"].sum(), "no_coords": p["no_coords"].sum()}])
    p = pd.concat([p.sort_values("rows", ascending=False), total], ignore_index=True)
    p["row_share"] = p["rows"] / p.loc[p["borough"] == "ALL", "rows"].iloc[0]
    p["no_coords_share"] = p["no_coords"] / p["rows"]
    p.insert(0, "dataset", dataset)
    return p


def descriptors(cmp_: DataFrame) -> pd.DataFrame:
    p = (
        cmp_.groupBy("descriptor", "kind")
        .agg(F.count("*").alias("rows"), F.sum((~F.col("coord_ok")).cast("int")).alias("no_coords"))
        .toPandas()
        .sort_values("rows", ascending=False, ignore_index=True)
    )
    # the group must be the one clean.py assigns; check silver against the code's own lists
    expected = p["descriptor"].map(
        lambda d: "dark" if d in clean.DARK else "placebo" if d in clean.PLACEBO else "other"
    )
    bad = p[expected != p["kind"]]
    if len(bad):
        raise SystemExit(
            "silver/complaints `kind` does not match clean.DARK / clean.PLACEBO; rebuild silver "
            f"with jobs/02_clean.py. Mismatches:\n{bad.to_string()}"
        )
    p["share"] = p["rows"] / p["rows"].sum()
    p["no_coords_share"] = p["no_coords"] / p["rows"]
    return p


def histogram(df: DataFrame, expr, name: str, size: int) -> pd.DataFrame:
    p = df.groupBy(expr.alias(name)).count().toPandas().set_index(name)
    p = p.reindex(range(size), fill_value=0).rename(columns={"count": "rows"}).reset_index()
    p["share"] = p["rows"] / p["rows"].sum()
    return p


# ---------------------------------------------------------------- figures

def fig_by_year(yr: pd.DataFrame, start: str) -> Path:
    fig, axes = plt.subplots(1, 2, figsize=(11, 3.6), gridspec_kw={"width_ratios": [2, 1]})
    for ax, (ds, color) in zip(axes, [("crashes", BLUE), ("complaints", ORANGE)]):
        d = yr[yr["dataset"] == ds]
        ok = d["silver_rows"] - d["no_coords"]
        ax.bar(d["year"], ok / 1e3, width=0.75, color=color, label="usable coordinates")
        ax.bar(d["year"], d["no_coords"] / 1e3, bottom=ok / 1e3, width=0.75, color=MISSING,
               label="no usable coordinates", edgecolor="white", linewidth=1)
        for x, top, s in zip(d["year"], d["silver_rows"] / 1e3, d["no_coords_share"]):
            ax.text(x, top, f"{s:.0%}", ha="center", va="bottom", fontsize=6.5, color=INK_2)
        ax.set_title(f"{ds.capitalize()} per year")
        ax.set_ylabel("rows (thousands)")
        ax.set_xticks(d["year"])
        ax.tick_params(axis="x", labelrotation=90)
        ax.grid(axis="x", visible=False)
    axes[0].legend(loc="upper right", fontsize=8)
    fig.text(0, -0.04, "Label above each bar: share without usable coordinates. Whole calendar years "
             f"(the analysis starts {start}); 2026 runs to the extraction date.", fontsize=7.5, color=INK_2)
    return save(fig, "profile_01_by_year.png")


def fig_borough(bb: pd.DataFrame, start: str) -> Path:
    named = ["BROOKLYN", "QUEENS", "MANHATTAN", "BRONX", "STATEN ISLAND"]
    order = named + sorted(set(bb["borough"]) - set(named) - {"(blank)", "ALL"}) + ["(blank)", "ALL"]
    order = [b for b in order if b in set(bb["borough"])]
    piv = bb.pivot(index="borough", columns="dataset", values="no_coords_share").reindex(order)[::-1]
    fig, ax = plt.subplots(figsize=(7.5, 3.8))
    y = range(len(piv))
    h = 0.38
    for off, (ds, color) in zip((h / 2, -h / 2), [("crashes", BLUE), ("complaints", ORANGE)]):
        vals = piv[ds]
        ax.barh([i + off for i in y], vals.fillna(0), height=h - 0.04, color=color, label=ds)
        for i, v in zip(y, vals):
            ax.text((0 if pd.isna(v) else v) + 0.008, i + off, "no rows" if pd.isna(v) else f"{v:.0%}",
                    va="center", fontsize=7, color=INK_2)
    ax.set_yticks(list(y), [b.title() if b not in ("(blank)", "ALL") else b for b in piv.index])
    ax.xaxis.set_major_formatter(matplotlib.ticker.PercentFormatter(1.0, decimals=0))
    ax.set_xlabel("share without usable coordinates")
    ax.set_xlim(0, 1.08)
    ax.set_title(f"Missing coordinates by borough, rows from {start} on", pad=18)
    ax.grid(axis="y", visible=False)
    ax.legend(loc="lower left", bbox_to_anchor=(0, 1.0), ncol=2, fontsize=8, borderaxespad=0.2)
    return save(fig, "profile_02_borough_coords.png")


def fig_descriptors(ds: pd.DataFrame, min_other: int = 1000) -> Path:
    """Every dark and placebo descriptor; 'other' descriptors below min_other rows folded into one bar."""
    keep = ds[(ds["kind"] != "other") | (ds["rows"] >= min_other)]
    rest = ds.drop(keep.index)
    if len(rest):
        fold = {"descriptor": f"{len(rest)} smaller 'other' descriptors", "kind": "other",
                "rows": rest["rows"].sum(), "share": rest["share"].sum()}
        keep = pd.concat([keep, pd.DataFrame([fold])], ignore_index=True)
    d = keep[::-1].reset_index(drop=True)
    cut = 2.6 * d["rows"].nlargest(2).iloc[-1]  # axis ends here; the largest bar is drawn cut
    fig, ax = plt.subplots(figsize=(8, 0.26 * len(d) + 1.2))
    ax.barh(d["descriptor"], d["rows"].clip(upper=cut), height=0.72, color=d["kind"].map(GROUP_COLOR))
    for i, (r, s) in enumerate(zip(d["rows"], d["share"])):
        label = f"{r:,} ({s:.1%})"
        if r > cut:
            ax.text(cut * 0.98, i, f"{label}, bar cut", ha="right", va="center", fontsize=7.5,
                    color="white", fontweight="bold")
        else:
            ax.text(r + cut * 0.01, i, label, va="center", fontsize=7, color=INK_2)
    ax.set_xlim(0, cut)
    ax.xaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f"{v:,.0f}"))
    ax.set_xlabel("complaints")
    ax.set_title("Complaint descriptors, by the group clean.py assigns")
    ax.grid(axis="y", visible=False)
    ax.tick_params(axis="y", labelsize=7.5)
    totals = ds.groupby("kind")["rows"].sum()
    handles = [plt.Rectangle((0, 0), 1, 1, color=c) for c in GROUP_COLOR.values()]
    ax.legend(handles, [f"{k} ({totals.get(k, 0):,})" for k in GROUP_COLOR], loc="lower right", fontsize=8)
    return save(fig, "profile_03_descriptors.png")


def fig_timing(minute: pd.DataFrame, hour: pd.DataFrame, start: str) -> Path:
    fig, axes = plt.subplots(1, 2, figsize=(10, 3.4), gridspec_kw={"width_ratios": [1.6, 1]})
    ax = axes[0]
    ax.bar(minute["minute"], minute["share"], width=0.8, color=BLUE)
    for m in (0, 30):
        s = minute.loc[minute["minute"] == m, "share"].iloc[0]
        ax.text(m, s, f":{m:02d}  {s:.1%}", ha="left", va="bottom", fontsize=7, color=INK_2)
    ax.axhline(1 / 60, color=INK_2, linewidth=0.8, linestyle="--", label="even spread (1/60 = 1.7%)")
    ax.legend(loc="upper right", fontsize=8)
    ax.set_xticks(range(0, 60, 5))
    ax.set_xlabel("minute of the hour")
    ax.set_title("Crash time, minute of the hour")
    ax = axes[1]
    ax.bar(hour["hour"], hour["share"], width=0.8, color=ORANGE)
    ax.set_xticks(range(0, 24, 3))
    ax.set_xlabel("hour of the day")
    ax.set_title("Complaint created time, hour of the day")
    for a in axes:
        a.yaxis.set_major_formatter(matplotlib.ticker.PercentFormatter(1.0, decimals=0))
        a.set_ylabel("share of rows")
        a.grid(axis="x", visible=False)
    fig.text(0, -0.05, f"Rows from {start} on. Times are NYC wall-clock time as recorded.",
             fontsize=7.5, color=INK_2)
    return save(fig, "profile_04_timing.png")


def save(fig, name: str) -> Path:
    FIG_DIR.mkdir(parents=True, exist_ok=True)
    path = FIG_DIR / name
    fig.savefig(path, facecolor="white")
    plt.close(fig)
    return path


# ---------------------------------------------------------------- main

def main() -> None:
    cfg, _ = job_args(__doc__)
    if cfg.is_remote:
        raise SystemExit("profile_data.py writes small local files; run it with a local data_root")
    start = cfg.analysis["start_date"]
    out = Path(cfg.path("profile"))
    out.mkdir(parents=True, exist_ok=True)

    spark = get_spark(cfg, "lightsout-profile")
    col = read_table(cfg, spark, "silver", "collisions").cache()
    cmp_ = read_table(cfg, spark, "silver", "complaints").cache()
    col_s = col.filter(F.col("crash_date") >= F.lit(start))
    cmp_s = cmp_.filter(F.to_date("created_ts") >= F.lit(start))

    dic = pd.concat([dictionary("collisions", col), dictionary("complaints", cmp_)], ignore_index=True)
    yr = pd.concat([
        by_year(col, "crash_date", raw_rows_per_year(spark, cfg, "collisions", False), "crashes"),
        by_year(cmp_, "created_ts", raw_rows_per_year(spark, cfg, "complaints", True), "complaints"),
    ], ignore_index=True)
    bb = pd.concat([by_borough(col_s, "crashes"), by_borough(cmp_s, "complaints")], ignore_index=True)
    ds = descriptors(cmp_)
    minute = histogram(col_s.filter(F.col("crash_ts").isNotNull()), F.minute("crash_ts"), "minute", 60)
    hour = histogram(cmp_s, F.hour("created_ts"), "hour", 24)

    for name, df in [("dictionary", dic), ("by_year", yr), ("by_borough", bb), ("descriptors", ds),
                     ("crash_minute", minute), ("complaint_hour", hour)]:
        df.to_csv(out / f"{name}.csv", index=False)

    def boro(dataset, b, key):
        r = bb[(bb["dataset"] == dataset) & (bb["borough"] == b)]
        return None if r.empty else float(r[key].iloc[0])

    at_0000 = col_s.filter(F.date_format("crash_ts", "HH:mm") == "00:00")
    midnight, midnight_ok = at_0000.count(), at_0000.filter("coord_ok").count()
    cmp_midnight = cmp_s.filter(F.date_format("created_ts", "HH:mm:ss") == "00:00:00").count()
    n_col_s, n_cmp_s = col_s.count(), cmp_s.count()
    extraction = json.loads(Path(cfg.path("raw", "extraction.json")).read_text())
    summary = {
        "start_date": start,
        "extraction_date": extraction.get("extraction_date"),
        "crashes_raw_rows": int(yr.loc[yr["dataset"] == "crashes", "raw_rows"].sum()),
        "crashes_silver_rows": col.count(),
        "crashes_first_date": str(col.agg(F.min("crash_date")).first()[0]),
        "crashes_last_date": str(col.agg(F.max("crash_date")).first()[0]),
        "crashes_since_start": n_col_s,
        "crashes_since_start_no_coords_share": boro("crashes", "ALL", "no_coords_share"),
        "crashes_since_start_blank_borough_share": boro("crashes", "(blank)", "row_share"),
        "crashes_blank_borough_no_coords_share": boro("crashes", "(blank)", "no_coords_share"),
        "crashes_since_start_at_0000": midnight,
        "crashes_since_start_at_0000_share": midnight / n_col_s,
        "crashes_since_start_at_0000_with_coords": midnight_ok,
        "crash_minute_00_share": float(minute.loc[0, "share"]),
        "crash_minute_30_share": float(minute.loc[30, "share"]),
        "crash_minute_multiple_of_5_share": float(minute.loc[minute["minute"] % 5 == 0, "share"].sum()),
        "complaints_raw_rows": int(yr.loc[yr["dataset"] == "complaints", "raw_rows"].sum()),
        "complaints_silver_rows": cmp_.count(),
        "complaints_all_no_coords_share": float(cmp_.agg(F.avg((~F.col("coord_ok")).cast("int"))).first()[0]),
        "complaints_since_start": n_cmp_s,
        "complaints_since_start_no_coords_share": boro("complaints", "ALL", "no_coords_share"),
        "complaints_since_start_blank_borough_share": boro("complaints", "(blank)", "row_share"),
        "complaints_since_start_at_000000": cmp_midnight,
        "complaints_since_start_at_000000_share": cmp_midnight / n_cmp_s,
        "complaint_created_08_to_12_share": float(hour.loc[8:11, "share"].sum()),
        "complaint_created_18_to_06_share": float(hour.loc[list(range(18, 24)) + list(range(0, 6)), "share"].sum()),
        "complaints_by_kind": {k: int(v) for k, v in ds.groupby("kind")["rows"].sum().items()},
        "descriptors": len(ds),
    }
    (out / "summary.json").write_text(json.dumps(summary, indent=2))

    figs = [fig_by_year(yr, start), fig_borough(bb, start), fig_descriptors(ds), fig_timing(minute, hour, start)]
    spark.stop()

    print(json.dumps(summary, indent=2))
    print(f"tables -> {out}")
    for f in figs:
        print(f"figure -> {f.relative_to(REPO_ROOT)}")


if __name__ == "__main__":
    main()
