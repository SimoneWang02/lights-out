# Lights Out

Streetlight outages and nighttime pedestrian collisions in New York City.
CS-GY 6513 Big Data, Fall 2026 — Yiyuchen Hu, Steven Kang, Simone Wang.

**Live site: https://simonewang02.github.io/lights-out/reports/dashboard.html**

The pipeline links NYPD Motor Vehicle Collisions to 311 Street Light Condition complaints by
place (H3 hexagons) and time (sunrise/sunset), estimates how crash risk changes at night while
a complaint is open, and ranks open complaints by the nighttime pedestrian risk around them.

## Run it

Requirements: [uv](https://docs.astral.sh/uv/) and a Java 17 runtime (`JAVA_HOME`, or a JDK
under `~/.local/jdk/current`). Spark 3.5 also runs on Java 8 or 11, but **not on Java 21**: there
Arrow fails with `sun.misc.Unsafe or java.nio.DirectByteBuffer.<init>(long, int) not available`,
and JVM flags do not fix it. `get_spark()` checks the version first and stops with a clear message.
Or skip the local setup and use Docker (next section).

```bash
uv sync                 # Python 3.11 environment with PySpark 3.5
uv run pytest           # unit tests, including the planted-effect test
./run_all.sh            # all eight stages; ./run_all.sh 5 reruns from stage 5
uv run python scripts/run_hive_queries.py --conf conf/local.yaml   # the hive/*.sql queries on the local tables
```

| Stage | Job | Reads | Writes |
|---|---|---|---|
| 1 | `jobs/01_ingest.py` | NYC Open Data API | `data/raw/` yearly CSVs |
| 2 | `jobs/02_clean.py` | raw CSV | `silver/collisions`, `silver/complaints`, `out/quality` |
| 3 | `jobs/03_keys.py` | silver | `gold/sun`, `gold/periods`, `gold/crashes`, `gold/complaints` |
| 4 | `jobs/04_exposure.py` | gold | `gold/exposure` |
| 5 | `jobs/05_effect.py` | gold | `out/effects`, `out/event_study` |
| 6 | `jobs/06_score.py` | gold | `out/cell_scores`, `out/score_curve`, `out/open_ranked` |
| 7 | `jobs/07_ml.py` | gold, `out/cell_scores` | `gold/ml_dataset`, `out/ml_metrics*`, `out/ml_predictions*` |
| 8 | `jobs/08_viz.py` | gold, out | `reports/figures/*.png`, `reports/tables/*`, `reports/map.html` |

All tables are Parquet under `data_root` from the config file. Every job takes
`--conf conf/<name>.yaml`; analysis parameters (H3 resolution, window lengths, training cut-off)
live there.

## Run with Docker (Spark cluster)

Same setup for everyone: Java 17, Python 3.11 and the locked dependencies, from a fresh clone.
`docker-compose.yml` starts a Spark standalone cluster from one image: a master and two workers,
each running one executor with 2 cores and a 1.5 GB heap. The `app` container runs the driver.
The repo is mounted at `/app` in every container, so the driver and both executors share the
same `data/` folder, which stands in for HDFS. All four containers together need about 8 GB of
memory.

```bash
docker compose run --rm app                         # build the image (first time) and run the tests
docker compose run --rm app uv run python jobs/01_ingest.py --limit 20000   # small sample download
docker compose run --rm --service-ports app ./run_all.sh 2   # stages 2-8 on the cluster
docker compose run --rm app uv run python scripts/run_hive_queries.py      # the hive/*.sql queries
docker compose down                                 # stop the master and workers
```

`run app` starts the master and workers first. While a job runs, the cluster UI at
http://localhost:8080 lists the two workers and the application, and the job UI at
http://localhost:4040 (only with `--service-ports`) shows each stage's tasks split across both
executors. `run_all.sh` prints how long each stage took.

The containers use `conf/docker.yaml`: the same analysis settings as `conf/local.yaml`, but data
under `data/docker/` and figures under `data/docker/reports/`, so a sample run never overwrites
the committed results in `reports/`. Hive is on, with Spark's built-in Derby metastore
(`metastore_db/` and `derby.log` in the repo root, both gitignored). For a full run, drop
`--limit`, or copy an existing `data/raw/` to `data/docker/raw/`.

## How the analysis works

**Time.** Sunrise and sunset for each date come from `astral` and are stored as a small lookup
table. A crash is "night" if it happens before sunrise or after sunset; a crash at 01:30
belongs to the previous evening's night. All timestamps are NYC wall-clock time.

**Space.** Each crash and complaint gets an H3 resolution-10 cell (hexagon edge about 66 m).
A complaint's footprint is its cell plus the six neighbours.

**Outage windows.** `closed_date` is not a reliable repair time (see Data caveats), so two
definitions run side by side:

- **A** — created to closed, capped at 90 days, rows with closed-before-created excluded;
- **B** — a fixed 7 days after the report, ignoring `closed_date` entirely.

**Effect estimate.** Each (cell, month) is its own control. Within it, night hours are split
into outage and non-outage, and crash rates are compared with a Mantel–Haenszel rate ratio.
The same ratio is computed for daytime crashes; a dead lamp cannot matter in daylight, so the
day ratio captures everything else that differs while a complaint is open. The headline number
is **night ratio ÷ day ratio**. Intervals come from a bootstrap that resamples neighbourhoods
(H3 resolution-8 cells).

**Checks on the estimate.**

- *Placebo complaints* — door open, wire exposed, lamp burning by day: the lamp still works,
  so these should show no night effect.
- *Event study* — crash rates in the footprint for the 28 nights before and after a report.
- *Sensitivity grid* — window definition, footprint size, cell resolution, twilight excluded,
  other crash outcomes.
- *Planted-effect test* (`tests/test_effect.py`) — a synthetic city with a known effect of 1.5
  and deliberate confounding by place and season; the estimator recovers 1.5, and recovers 1.0
  when no effect is planted.

**Priority score.** Nighttime pedestrian crashes in a complaint's footprint during the training
period (April 2020–2024), shrunk toward the borough average with a gamma–Poisson model because most
footprints have zero or one crash. Tested on complaints from 2025 on: share of nearby crashes
reached by the top k% of complaints by score, against arrival order.

**Classifier.** Spark MLlib logistic regression and gradient-boosted trees predicting a
nighttime pedestrian crash in the footprint in the 7 nights after the report, trained on
April 2021–2024 and tested on 2025 onward, compared with the priority score as a baseline.

## Results

From data extracted on 2026-11-17. The analysis covers 2020-03-31 to 2026-11-12: it starts 90 days
after the 311 data does, so outages already open on day one are known. Crashes logged at exactly
00:00 (an unknown time) are left out. Figures are in
`reports/figures/`, the numbers behind them in `reports/tables/`, the map in `reports/map.html` ([live](https://simonewang02.github.io/lights-out/reports/map.html)).

**1. No measurable rise in crash risk while a streetlight complaint is open.**

| Analysis | Night ÷ day ratio | 95% interval | Night crashes during outage |
|---|---|---|---|
| Main (closed-date window, 7-cell footprint), pedestrian | 0.96 | 0.87 – 1.06 | 4,262 |
| Fixed 7-day window, pedestrian | 1.03 | 0.96 – 1.11 | 2,228 |
| Closed-date window capped at 30 days, pedestrian | 1.02 | 0.94 – 1.11 | 2,544 |
| Any injury crash | 1.00 | 0.95 – 1.04 | 18,591 |
| All crashes | 1.02 | 0.99 – 1.04 | 44,016 |
| Placebo complaints, closed-date window | 1.01 | 0.78 – 1.29 | 392 |
| Placebo complaints, fixed window | 0.96 | 0.82 – 1.13 | 310 |

Every variant sits at 1.0 within its interval. For pedestrian crashes the intervals exclude an
increase above roughly 6 to 11%, depending on the window definition (16% when only the
complaint's own cell counts). This is a statement about
*open complaints*; because reports lag the true outage, a small real effect of a dark lamp
cannot be excluded.

The null is not a pipeline failure: duplicating half of the night pedestrian crashes inside
outage windows in the real data (a planted effect of 1.5) moves the main ratio from 0.96 to
1.44 (1.30 - 1.58), against 1.44 expected (`scripts/planted_real.py`, output in
`reports/tables/02_planted_real.csv`).

The event study agrees: in the week before a report the night ÷ day ratio is 1.05
(0.97 – 1.13) relative to the earlier baseline, and 1.04 (0.96 – 1.12) in the week after.

**2. Darkness itself clearly matters.** Between 17:00 and 19:00 there are 521 pedestrian
crashes per 100 days in November–January, when those hours are dark, against 270 in May–July,
when they are light. Midday (12:00–14:00) changes far less: 237 against 210.

**3. Ranking by score beats arrival order by a wide margin.** On 57,245 complaints from 2025
onward (718 night pedestrian crashes nearby in the 7 nights after the report):

| Complaints handled first | Crashes covered, by score | By arrival order |
|---|---|---|
| 10% | 31% | 9% |
| 20% | 50% | 20% |
| 50% | 85% | 53% |

The gain comes from where crashes concentrate, not from an outage effect: the score sends
crews first to places where pedestrians are hit at night anyway.

**4. The classifier adds little over the score for pedestrian crashes.** Top-decile lift on
the test period: logistic regression 3.3, gradient-boosted trees 3.3, priority score 3.1,
last year's count alone 2.3 (base rate 1.2%). For the broader target "any night crash in the
next 7 nights" (base rate 10.1%) the models help more: PR area 0.25 to 0.26 against 0.20 for the score.

## Data caveats

Full data profile (data dictionary, counts by year and borough, descriptors, timing): [docs/DATA.md](docs/DATA.md).

- About 14% of dark-lamp complaints have a closed date *before* the created date and about a
  third close within a day; the resolution text is one generic sentence. Hence the two window
  definitions.
- About 18% of complaints and 7% of crashes have no usable coordinates and are excluded.
  Most of those complaints do carry street names, so they could be recovered by geocoding.
- A complaint marks when someone *reported* a lamp, not when it failed. Unreported dark nights
  count as "no outage", which pulls the estimate toward no effect.
- Crashes are police-reported only.

## Running on NYU Dataproc

On the cluster's login node, from a copy of the repo that includes `data/raw` (stage 1 needs the
internet, so run it locally first). The exact raw data behind the reported results (extracted
2026-11-17) is attached to a GitHub release, so a fresh clone can fetch it instead:

```bash
git clone https://github.com/SimoneWang02/lights-out.git && cd lights-out
curl -L https://github.com/SimoneWang02/lights-out/releases/download/data-2026-11-17/lightsout_raw_2026-11-17.tar.gz | tar xz
```

Then:

```bash
scripts/dataproc_submit.sh "$(whoami)"                    # upload data/raw to HDFS, run stages 2-8
scripts/dataproc_submit.sh "$(whoami)" 5 8 --skip-upload  # rerun stages 5-8
scripts/dataproc_submit.sh "$(whoami)" --h3-mode driver   # h3 not installed on the executors
```

The argument is your login on the cluster, whose HDFS home is `/user/<user>` (on NYU's Dataproc
that is `<netid>_nyu_edu`, not the bare NetID). The script fills it into a copy of
`conf/dataproc.yaml` (`conf/dataproc.<user>.yaml`, gitignored), puts the Hive database inside
that HDFS folder, uploads `data/raw` to `/user/<user>/lightsout/raw`, zips `src/lightsout` and
`spark-submit`s each stage.

- Every stage is submitted with `--deploy-mode client`, so the driver runs on the node you
  submit from and finds the config file and packages installed there with `pip install --user`.
- `astral` and `pyyaml` are needed on the driver only. `h3` is needed on executors for stages
  3–7. Either ship a packed environment (pass `--archives env.tar.gz#environment
  --conf spark.pyspark.python=./environment/bin/python --conf spark.pyspark.driver.python=$(which python3)`
  through `SPARK_SUBMIT_OPTS_EXTRA`), or use `--h3-mode driver`, which computes cells on the
  driver and needs `h3` only there.
- With `hive: true`, every table is also registered as `lightsout_<user>.<layer>_<name>`.
  To run the example queries in `hive/`:
  `spark-submit --deploy-mode client --py-files lightsout.zip scripts/run_hive_queries.py --conf conf/dataproc.<user>.yaml`.
