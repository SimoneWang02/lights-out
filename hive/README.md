# Hive queries

One question per file. Each runs as-is in the Hive CLI, beeline or `spark-sql`
on a cluster where the pipeline registered its tables. On Dataproc, change
`lightsout` in the `USE` line to the database in your config.

| File | Question |
|---|---|
| [01_day_vs_night_by_year.sql](01_day_vs_night_by_year.sql) | Pedestrian crashes and deaths by year, day vs night |
| [02_crash_rate_dark_vs_light_hours.sql](02_crash_rate_dark_vs_light_hours.sql) | Crashes per hour of darkness vs daylight, by month |
| [03_how_long_complaints_stay_open.sql](03_how_long_complaints_stay_open.sql) | How long dark-lamp complaints stay open |
| [04_night_crashes_during_outages.sql](04_night_crashes_during_outages.sql) | Night crashes during an outage, by borough (joins the 95.5M row exposure table) |
| [05_blocks_with_most_outage_nights.sql](05_blocks_with_most_outage_nights.sql) | Blocks with the most outage nights |
| [06_open_complaints_ranked.sql](06_open_complaints_ranked.sql) | Open complaints: our ranking vs arrival order |
| [07_effect_estimates.sql](07_effect_estimates.sql) | The effect estimates |

To run all seven in order:

```bash
docker compose run --rm app uv run python scripts/run_hive_queries.py      # Docker cluster
uv run python scripts/run_hive_queries.py --conf conf/local.yaml           # local tables, no Hive
```

The tables:

| Table | One row per |
|---|---|
| `gold_crashes` | crash since 2020-03-31 with usable coordinates, with its H3 cell and day or night |
| `gold_complaints` | dark-lamp or placebo complaint with usable coordinates |
| `gold_periods` | date and day or night period, with its length in hours |
| `gold_exposure` | cell, date and period covered by an open complaint (95.5M rows) |
| `out_open_ranked` | complaint still open at the end of the data, with both ranks |
| `out_effects` | version of the effect estimate |
