# Data profile

This page describes the two source datasets as the pipeline sees them: the raw CSVs and the
silver tables written by stage 2 (`jobs/02_clean.py`). It adds to the stage-2 quality table
(`out/quality`) and the "Data caveats" section of the [README](../README.md). All numbers come from
`scripts/profile_data.py`.

## Sources

| Dataset | Publisher | Link | Rows downloaded |
|---|---|---|---|
| Motor Vehicle Collisions – Crashes | NYPD, via NYC Open Data | [h9gi-nx95](https://data.cityofnewyork.us/Public-Safety/Motor-Vehicle-Collisions-Crashes/h9gi-nx95) | 2,305,982 (2012-07-01 to 2026-11-13) |
| 311 Service Requests, Street Light Condition | NYC 311, via NYC Open Data | [erm2-nwe9](https://data.cityofnewyork.us/Social-Services/311-Service-Requests-from-2020-to-Present/erm2-nwe9) | 313,487 (from 2020-01-01) |

Both were downloaded through the Socrata (SoQL) API as one CSV per calendar year
(`jobs/01_ingest.py`). Extraction date: **2026-11-17** (`data/raw/extraction.json`).
Cleaning drops no rows in either dataset: the raw and silver row counts are equal.

**Dates used below.** The analysis start date comes from the config (`analysis.start_date`,
currently **2020-03-31**). The per-borough shares and the time-of-day distributions use rows
from that date on. The per-year table uses whole calendar years. The data dictionary and the
descriptor counts use every silver row.

## Data dictionary

These are the columns that `clean.py` keeps in the silver tables. Every later stage reads its
data from these tables. "Null share" counts values that are null or blank. "Example" is
the most common non-null value, with ties broken by the lowest value.

**Crashes (`silver/collisions`)**

| Column | Type | Null share | Distinct | Example (most common value) |
|---|---|---|---|---|
| `collision_id` | string | 0% | 2,305,982 | `000008347c2c9ef23a99545a0a815898` |
| `crash_ts` | timestamp | 0% | 1,321,511 | `2015-01-18 08:00:00` |
| `crash_date` | date | 0% | 5,249 | `2014-01-21` |
| `borough` | string | 29.3% | 5 | `BROOKLYN` |
| `zip_code` | string | 30.4% | 236 | `11207` |
| `lat` | double | 10.4% | 131,435 | `0.0` |
| `lon` | double | 10.4% | 101,953 | `0.0` |
| `coord_ok` | boolean | 0% | 2 | `True` |
| `on_street_name` | string | 22.2% | 15,008 | `BROADWAY` |
| `cross_street_name` | string | 38.5% | 16,135 | `BROADWAY` |
| `off_street_name` | string | 81.8% | 253,004 | `772 EDGEWATER ROAD` |
| `persons_injured` | int | 0% | 32 | `0` |
| `persons_killed` | int | 0% | 7 | `0` |
| `ped_injured` | int | 0% | 15 | `0` |
| `ped_killed` | int | 0% | 6 | `0` |
| `cyclist_injured` | int | 0% | 5 | `0` |
| `cyclist_killed` | int | 0% | 3 | `0` |
| `motorist_injured` | int | 0% | 31 | `0` |
| `motorist_killed` | int | 0% | 6 | `0` |
| `factor_1` | string | 0.4% | 70 | `Unspecified` |
| `vehicle_1` | string | 0.8% | 1,989 | `Sedan` |
| `is_ped` | boolean | 0% | 2 | `False` |

**Complaints (`silver/complaints`)**

| Column | Type | Null share | Distinct | Example (most common value) |
|---|---|---|---|---|
| `unique_key` | string | 0% | 313,487 | `45284057` |
| `created_ts` | timestamp | 0% | 244,914 | `2021-12-17 17:05:00` |
| `closed_ts` | timestamp | 3.6% | 205,999 | `2026-10-29 00:00:00` |
| `descriptor` | string | 0% | 53 | `Street Light Out` |
| `kind` | string | 0% | 3 | `dark` |
| `interval_quality` | string | 0% | 3 | `valid` |
| `duration_days` | double | 3.6% | 61,438 | `0.0` |
| `status` | string | 0% | 4 | `Closed` |
| `address_type` | string | 0% | 4 | `INTERSECTION` |
| `borough` | string | 5.3% | 6 | `QUEENS` |
| `incident_zip` | string | 17.5% | 205 | `10465` |
| `incident_address` | string | 61.5% | 59,330 | `CENTRAL PARK` |
| `street_name` | string | 61.5% | 8,182 | `CENTRAL PARK` |
| `intersection_street_1` | string | 18.0% | 9,346 | `BROADWAY` |
| `intersection_street_2` | string | 18.0% | 10,043 | `BROADWAY` |
| `detail` | string | 0% | 8 | `Location Type: Intersection` |
| `lat` | double | 18.2% | 52,358 | `40.7823693296991` |
| `lon` | double | 18.2% | 52,358 | `-73.96523773584458` |
| `coord_ok` | boolean | 0% | 2 | `True` |

`coord_ok` is true when latitude and longitude fall inside the NYC bounding box in the config.
The most common crash latitude and the most common crash longitude are both `0.0` (8,518 rows
each), so `coord_ok` is false for more crashes than the null share of `lat` alone shows.

## Findings

### Rows and coordinates per year

![Rows per year, split by usable coordinates](../reports/figures/profile_01_by_year.png)

- Crashes without usable coordinates were 15–16% of each year from 2012 to 2016, 6–10% from 2017 to 2024, and 3% in 2025 and 2026.
- Complaints without usable coordinates were 42% in 2020 and 36% in 2021, then 4–7% each year from 2022 on.
- The README and the report give "about 18%" of complaints without coordinates. That matches all complaints from 2020-01-01 (18.2%). From the analysis start date of 2020-03-31 the share is 16.8%. Almost all of the gap is in 2020 and 2021, so the loss is not spread evenly over time.
- The README and the report give 7% for crashes since the start date. The profile gets 7.3% for the same rows.
- Crash volume per year roughly halved between 2019 (211,487) and 2020 (112,924), and it has fallen in each full year since.

### Boroughs

![Share without usable coordinates by borough](../reports/figures/profile_02_borough_coords.png)

- 26.1% of crashes since 2020-03-31 have a blank borough. 19.1% of those also lack usable coordinates, against 3–4% in each named borough.
- Of complaints since 2020-03-31, 4.9% have a blank borough and 0.7% say "UNSPECIFIED". Nearly all of these have no usable coordinates (100% and 97%).
- Among named boroughs, complaints lack coordinates most often in Manhattan (23%) and the Bronx (15%), and least often in Staten Island (1%).

### Complaint descriptors

![Complaint descriptors by group](../reports/figures/profile_03_descriptors.png)

- There are 53 distinct descriptors. The groups come from the `DARK` and `PLACEBO` lists in `src/lightsout/clean.py`. The script checks that every silver row's `kind` matches those lists.
- Dark: 253,749; placebo: 30,369; other: 29,369. These match the quality table and the report.
- "Street Light Out" alone is 226,111 complaints (72.1%). Every other descriptor is 3% or less.
- The dark group includes "Flood Light Lamp Missing" (52) and "Flood Light Lamp Dim" (42).

### Time of day

![Crash minute of the hour and complaint hour of the day](../reports/figures/profile_04_timing.png)

- Crash times are rounded. 16.9% of crashes since 2020-03-31 are logged at minute :00 and 10.5% at :30, against 1.7% if minutes were spread evenly. 65.0% fall on a multiple of five minutes. So day/night labels within a few minutes of sunrise or sunset are uncertain. The pipeline's sensitivity check that drops crashes within 30 minutes of sunrise or sunset covers this.
- 11,136 crashes since 2020-03-31 (1.8%) are logged at exactly 00:00, and 10,411 of them have usable coordinates. The report says about 10,600 such crashes are dropped. The profile counts every silver row from the start date to the last crash date (2026-11-13), so its count can differ from the report's.
- Complaint created times show no such pile-up: only 90 are at exactly 00:00:00. 44.7% of complaints are created between 08:00 and 12:00, and 24.2% between 18:00 and 06:00.

## How to reproduce

After stage 2, run `uv run python scripts/profile_data.py --conf conf/local.yaml`. It writes tables to `data/profile/` and figures to `reports/figures/`.
