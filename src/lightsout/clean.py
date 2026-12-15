"""Stage 2: raw CSV -> typed, de-duplicated silver tables, plus a data-quality table.

Rows with unusable coordinates are kept and flagged (``coord_ok``) rather than dropped, so
the quality table can count them.
"""
from __future__ import annotations

import re

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .config import Config
from .spark import read_table, write_table

COMPLAINT_TYPE = "Street Light Condition"

# The lamp gives no (or clearly reduced) light at night.
DARK = [
    "Street Light Out",
    "Multiple Street Lights Out",
    "Street Light Lamp Missing",
    "Street Light Lamp Dim",
    "Street Light Cycling",
    "Lamppost Knocked Down",
    "Lamppost Missing",
    "Fixture/Luminaire Missing",
    "Flood Light Lamp Out",
    "Flood Light Lamp Cycling",
    "Flood Light Lamp Missing",
    "Flood Light Lamp Dim",
]
# Something is wrong with the pole, but the lamp still lights the street at night.
# These complaints should show no nighttime effect and serve as a negative control.
PLACEBO = [
    "Lamppost Base Door/Cover Open",
    "Lamppost Base Door/Cover Damaged",
    "Lamppost Base Door/Cover Missing",
    "Fixture/Luminaire Door Open",
    "Street Light Dayburning",
    "Multiple St Lts Dayburning",
    "Flood Light Lamp Dayburning",
    "Lamppost Wire Exposed",
    "Foreign Attachment On Lamppost",
]

# The portal's CSV export renamed two columns; map them back to the API names.
_ALIASES = {
    "problem_formerly_complaint_type": "complaint_type",
    "problem_detail_formerly_descriptor": "descriptor",
    "additional_details": "descriptor_2",
    # the collisions API spells these two without the underscore
    "vehicle_type_code1": "vehicle_type_code_1",
    "vehicle_type_code2": "vehicle_type_code_2",
}


# ---------------------------------------------------------------------------
# Small helpers shared by both datasets
# ---------------------------------------------------------------------------


def normalize_columns(df: DataFrame) -> DataFrame:
    """'CRASH DATE' -> 'crash_date', 'Problem (formerly Complaint Type)' -> 'complaint_type'."""
    out = df
    for old in df.columns:
        # Lower-case the header, then turn every run of spaces or punctuation into one "_".
        new = re.sub(r"[^0-9a-z]+", "_", old.strip().lower()).strip("_")
        new = _ALIASES.get(new, new)
        if new != old:
            out = out.withColumnRenamed(old, new)
    return out


def _ts(col):
    """Parse the timestamp formats used by the API (ISO) and by the portal export (US style).

    A format that does not match gives null, so coalesce keeps the first one that parses.
    """
    text = F.trim(col)
    return F.coalesce(
        F.to_timestamp(text, "yyyy-MM-dd'T'HH:mm:ss.SSS"),
        F.to_timestamp(text, "yyyy-MM-dd'T'HH:mm:ss"),
        F.to_timestamp(text, "MM/dd/yyyy hh:mm:ss a"),
    )


def _coord_ok(cfg: Config, lat, lon):
    """True when the point is inside the NYC bounding box.

    A missing coordinate makes the comparison null, and coalesce turns that null into False.
    Placeholder points such as (0, 0) fall outside the box, so they are flagged too.
    """
    south, west, north, east = cfg.nyc["bbox"]
    inside = lat.between(south, north) & lon.between(west, east)
    return F.coalesce(inside, F.lit(False))


def _int(name):
    """A count column as an integer; blank or non-numeric cells become 0."""
    return F.coalesce(F.col(name).cast("int"), F.lit(0))


def _count_if(condition):
    """Number of rows where the condition is true (true -> 1, false -> 0, then add up)."""
    return F.sum(condition.cast("int"))


def _read_csv(spark: SparkSession, path: str, multiline: bool) -> DataFrame:
    return (
        spark.read.option("header", True)
        .option("quote", '"')
        # A quote inside a quoted field is written as two quotes ("").
        .option("escape", '"')
        .option("multiLine", multiline)
        .csv(path)
    )


# ---------------------------------------------------------------------------
# Cleaning: one function per dataset
# ---------------------------------------------------------------------------


def clean_collisions(cfg: Config, raw: DataFrame) -> DataFrame:
    df = normalize_columns(raw)

    # The date comes as "09/11/2021" in the portal export and as "2021-09-11T00:00:00.000"
    # from the API. For the second form the first 10 characters are the date.
    date_str = F.trim(F.col("crash_date"))
    crash_date = F.coalesce(
        F.to_date(date_str, "MM/dd/yyyy"),
        F.to_date(F.substring(date_str, 1, 10), "yyyy-MM-dd"),
    )

    # The time is a separate column without a leading zero ("2:39"). Pad it to "02:39",
    # then glue date and time together and parse them as one timestamp.
    hhmm = F.lpad(F.trim(F.col("crash_time")), 5, "0")
    date_and_time = F.concat_ws(" ", F.date_format(crash_date, "yyyy-MM-dd"), hhmm)
    crash_ts = F.to_timestamp(date_and_time, "yyyy-MM-dd HH:mm")

    lat = F.col("latitude").cast("double")
    lon = F.col("longitude").cast("double")

    out = df.select(
        # identity and time
        F.col("collision_id").cast("string").alias("collision_id"),
        crash_ts.alias("crash_ts"),
        crash_date.alias("crash_date"),
        # location (text fields are trimmed and upper-cased so the same street always matches)
        F.upper(F.trim("borough")).alias("borough"),
        F.col("zip_code").alias("zip_code"),
        lat.alias("lat"),
        lon.alias("lon"),
        _coord_ok(cfg, lat, lon).alias("coord_ok"),
        F.upper(F.trim("on_street_name")).alias("on_street_name"),
        F.upper(F.trim("cross_street_name")).alias("cross_street_name"),
        F.upper(F.trim("off_street_name")).alias("off_street_name"),
        # injuries and deaths
        _int("number_of_persons_injured").alias("persons_injured"),
        _int("number_of_persons_killed").alias("persons_killed"),
        _int("number_of_pedestrians_injured").alias("ped_injured"),
        _int("number_of_pedestrians_killed").alias("ped_killed"),
        _int("number_of_cyclist_injured").alias("cyclist_injured"),
        _int("number_of_cyclist_killed").alias("cyclist_killed"),
        _int("number_of_motorist_injured").alias("motorist_injured"),
        _int("number_of_motorist_killed").alias("motorist_killed"),
        # context
        F.col("contributing_factor_vehicle_1").alias("factor_1"),
        F.col("vehicle_type_code_1").alias("vehicle_1"),
    )

    # A pedestrian crash is one where at least one pedestrian was injured or killed.
    out = out.withColumn("is_ped", (F.col("ped_injured") + F.col("ped_killed")) > 0)

    # collision_id is the key: drop rows without one and keep a single row per id.
    return out.filter(F.col("collision_id").isNotNull()).dropDuplicates(["collision_id"])


def clean_complaints(cfg: Config, raw: DataFrame) -> DataFrame:
    df = normalize_columns(raw).filter(F.col("complaint_type") == COMPLAINT_TYPE)

    lat = F.col("latitude").cast("double")
    lon = F.col("longitude").cast("double")
    created = _ts(F.col("created_date"))
    closed = _ts(F.col("closed_date"))

    # Sort each complaint into a group by its descriptor: "dark" is the treatment,
    # "placebo" is the negative control, "other" is everything else.
    desc = F.trim(F.col("descriptor"))
    kind = (
        F.when(desc.isin(DARK), "dark")
        .when(desc.isin(PLACEBO), "placebo")
        .otherwise("other")
    )

    # Can the created -> closed interval be trusted?
    #   open     - no closed date yet
    #   negative - closed before it was created (a data-entry error)
    #   valid    - everything else
    quality = (
        F.when(closed.isNull(), "open")
        .when(closed < created, "negative")
        .otherwise("valid")
    )

    # How long the complaint stayed open: seconds between the two timestamps, divided by
    # the 86,400 seconds in a day. Null while the complaint is still open.
    duration_days = (F.unix_timestamp(closed) - F.unix_timestamp(created)) / 86400.0

    out = df.select(
        # identity and time
        F.col("unique_key").cast("string").alias("unique_key"),
        created.alias("created_ts"),
        closed.alias("closed_ts"),
        # what was reported
        desc.alias("descriptor"),
        kind.alias("kind"),
        quality.alias("interval_quality"),
        duration_days.alias("duration_days"),
        F.col("status").alias("status"),
        # location
        F.upper(F.trim("address_type")).alias("address_type"),
        F.upper(F.trim("borough")).alias("borough"),
        F.col("incident_zip").alias("incident_zip"),
        F.upper(F.trim("incident_address")).alias("incident_address"),
        F.upper(F.trim("street_name")).alias("street_name"),
        F.upper(F.trim("intersection_street_1")).alias("intersection_street_1"),
        F.upper(F.trim("intersection_street_2")).alias("intersection_street_2"),
        F.col("descriptor_2").alias("detail"),
        lat.alias("lat"),
        lon.alias("lon"),
        _coord_ok(cfg, lat, lon).alias("coord_ok"),
    )

    # A complaint needs its key and a start time to be usable; keep a single row per key.
    has_key_and_start = F.col("unique_key").isNotNull() & F.col("created_ts").isNotNull()
    return out.filter(has_key_and_start).dropDuplicates(["unique_key"])


# ---------------------------------------------------------------------------
# Data quality: count what the cleaning kept, flagged and lost
# ---------------------------------------------------------------------------


def quality_collisions(cfg: Config, raw: DataFrame, clean: DataFrame) -> list[tuple[str, str, int]]:
    """Rows for the quality table, as (dataset, metric, value)."""
    # Only crashes on or after the analysis start date are used later on.
    since = F.col("crash_date") >= F.lit(cfg.analysis["start_date"])
    is_ped = F.col("is_ped")
    coord_ok = F.col("coord_ok")

    # One pass over the table computes every count; each alias becomes a metric name.
    counts = clean.agg(
        F.count("*").alias("rows_clean"),
        _count_if(F.col("crash_ts").isNull()).alias("unparsed_timestamp"),
        _count_if(since).alias("since_start"),
        _count_if(since & is_ped).alias("since_start_pedestrian"),
        _count_if(since & ~coord_ok).alias("since_start_bad_coords"),
        _count_if(since & is_ped & coord_ok).alias("since_start_pedestrian_usable"),
    ).first()

    rows = [("collisions", "rows_raw", raw.count())]
    # `or 0`: a sum over no rows is null.
    rows += [("collisions", metric, int(value or 0)) for metric, value in counts.asDict().items()]
    return rows


def quality_complaints(clean: DataFrame) -> list[tuple[str, str, int]]:
    """Rows for the quality table, as (dataset, metric, value)."""
    kind = F.col("kind")
    dark = kind == "dark"
    coord_ok = F.col("coord_ok")
    interval = F.col("interval_quality")
    days = F.col("duration_days")

    counts = clean.agg(
        F.count("*").alias("rows_clean"),
        # how many complaints fall in each group
        _count_if(dark).alias("dark"),
        _count_if(kind == "placebo").alias("placebo"),
        _count_if(kind == "other").alias("other"),
        # coordinates outside NYC or missing
        _count_if(~coord_ok).alias("bad_coords"),
        _count_if(dark & ~coord_ok).alias("dark_bad_coords"),
        # how reliable the outage intervals are
        _count_if(dark & (interval == "negative")).alias("dark_closed_before_created"),
        _count_if(dark & (interval == "open")).alias("dark_no_closed_date"),
        _count_if(dark & (interval == "valid") & (days < 1)).alias("dark_closed_within_1_day"),
        _count_if(dark & (days >= 90)).alias("dark_open_90_days_plus"),
    ).first()

    return [("complaints", metric, int(value or 0)) for metric, value in counts.asDict().items()]


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def run(cfg: Config, spark: SparkSession) -> DataFrame:
    # Both sources have quoted fields with line breaks (the collisions `location` column, 311
    # free text), so both need multiline parsing. Files are one per year, so reading still
    # parallelises across files.
    #
    # Each table is written and then read back, so the quality counts below run on the
    # saved Parquet files instead of parsing and cleaning the raw CSV a second time.
    raw_col = _read_csv(spark, cfg.path("raw", "collisions"), multiline=True)
    write_table(cfg, clean_collisions(cfg, raw_col), "silver", "collisions")
    col = read_table(cfg, spark, "silver", "collisions")

    raw_cmp = _read_csv(spark, cfg.path("raw", "complaints"), multiline=True)
    write_table(cfg, clean_complaints(cfg, raw_cmp), "silver", "complaints")
    cmp_ = read_table(cfg, spark, "silver", "complaints")

    rows = quality_collisions(cfg, raw_col, col) + quality_complaints(cmp_)
    quality = spark.createDataFrame(rows, "dataset string, metric string, value long").coalesce(1)
    write_table(cfg, quality, "out", "quality")
    return quality
