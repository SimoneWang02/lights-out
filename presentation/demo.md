# Run of show

The session is 15 minutes and has no slides. We present from the dashboard
(`reports/dashboard.html`), run the Hive queries on the Spark cluster, and finish on the map
(`reports/map.html`). The dashboard reads top to bottom in the order we speak. Everything runs
on one laptop. Nothing is downloaded or recomputed live.

| Minutes | Part | Screen |
|---|---|---|
| 0:00 - 1:00 | 1. The question and the two datasets | dashboard, top |
| 1:00 - 3:30 | 2. What the data looks like (4 charts) | dashboard |
| 3:30 - 7:30 | 3. The analysis (4 charts) | dashboard |
| 7:30 - 8:30 | 4. Findings | dashboard |
| 8:30 - 9:30 | 5. The Spark jobs | dashboard |
| 9:30 - 11:30 | 6. Hive SQL on the cluster | terminal, cluster page |
| 11:30 - 13:30 | 7. The map | dashboard, then `map.html` |
| 13:30 - 15:00 | Buffer and wrap-up | |

## Before the session

Do this the morning of the session and again 10 minutes before it.

- [ ] `git pull`. Check that `data/docker/gold`, `data/docker/out` (the full run on the Docker
      cluster), `metastore_db/` (its Hive tables) and `reports/map.html` exist. The data isn't in
      git, so only the laptop that ran the pipeline can present.
- [ ] `uv run pytest -q`: every test passes.
- [ ] Docker Desktop is running. Start the cluster and leave it up:
      `docker compose up -d spark-master spark-worker-1 spark-worker-2`
- [ ] Terminal 1, the web server for the dashboard and the map. Leave it running:
      `uv run python -m http.server 8000 --bind 127.0.0.1 --directory reports`
- [ ] Browser tab 1: http://localhost:8000/dashboard.html, scrolled to the top. The charts need
      internet (fonts and the chart library). Without it the page shows the report's images
      instead, which is still presentable. Zoom the browser until the chart labels read from the
      back of the room, and rehearse the scrolling at that zoom.
- [ ] Browser tab 2: http://localhost:8080. Both workers show as ALIVE.
- [ ] Browser tab 3: http://localhost:8000/map.html. The street map needs internet. Without it, the
      hexagons and dots still show, on a blank background.
- [ ] Terminal 2, in the repo root: font at least 18 pt, window wide enough that the query
      tables don't wrap (about 140 columns).
- [ ] Close other heavy apps. The cluster and its driver need about 8 GB.
- [ ] Do a dry run of part 6, so the image and the uv cache are warm. Each run adds one more
      `lightsout-hive-queries` to Completed Applications; in the session, click the newest one.

## 1. The question and the two datasets (1 min)

Dashboard, top block.

Say: "We ask whether a reported streetlight outage raises night pedestrian crashes nearby, and
where repair crews should go first. Two datasets from NYC Open Data: 2.3 million NYPD crash
records and 313 thousand 311 streetlight complaints, 788 MB of CSV. After cleaning we use 578
thousand crashes and 234 thousand complaints. One warning already: 14% of dark-lamp complaints
are closed before they were created, so we never trust the closed date alone."

## 2. What the data looks like (2.5 min, about 35 s a chart)

Each chart explains one decision in the pipeline. Say the decision, not the chart.

| Chart | Say |
|---|---|
| Rows per year | "The 311 data starts in 2020, and crashes halved that year, so the analysis starts on 2020-03-31. Grey is rows without coordinates: 42% of complaints in 2020, 4 to 7% from 2022." |
| Missing coordinates by borough | "We match crashes to complaints by coordinates, so rows without them are lost, and not evenly: 23% of Manhattan complaints. Borough can't replace coordinates, because 26% of crashes leave it blank." |
| Complaint descriptors | "One descriptor, Street Light Out, is 72% of complaints. We group the 53 descriptors: dark lamps, and a placebo group where the pole has a problem but the lamp works. The placebo should show no effect, and we come back to it." |
| Crash minute and complaint hour | "Police round crash times: 17% at minute :00 and 10% at :30. So near sunrise and sunset we can't be sure of day or night, and one version of the analysis drops those crashes. Complaints are mostly filed in the morning: a report marks when someone called, not when the lamp went dark." |

## 3. The analysis (4 min, about 1 min a chart)

| Chart | Say |
|---|---|
| Evening crashes follow the dark | "Pedestrian crashes by hour and month, with sunrise and sunset drawn on. The 17:00 to 19:00 band is darkest in winter, when it is after sunset. So darkness matters in general." |
| An open complaint shows no measurable effect | "Now the lamps. Same streets, same month, with and without an open complaint, at night, divided by the same ratio in daytime. The estimate is 0.96, and its interval includes 1.0. The placebo group sits at 1.01." |
| No jump when a lamp is reported | "Crash rates in the 28 nights before and after a report. Nothing jumps at night 0." |
| Ranking by score beats arrival order | "The estimate is null, but the data is still useful for deciding where to go first. Rank open complaints by how many pedestrians are hit there at night: the top 10% reaches 31% of the next week's nearby night crashes. Arrival order reaches 9%." |

## 4. Findings (1 min)

Read the four numbers across: 1.9 times, 0.96, 31% against 9%, 1.44.

Say for the last one: "Before we trust a null result, we check that the method can find a real
effect. We planted an effect of 1.5 on top of the real data, expected 1.44, and measured 1.44."

## 5. The Spark jobs (1 min)

Dashboard, the "Spark jobs" block.

Say: "Eight PySpark jobs: CSV to Parquet, a 95.5 million row exposure table, Hive tables, and
MLlib. On a Spark standalone cluster in Docker, a master and two workers, jobs 2 to 8 take about
5 minutes. We ran the same jobs once on NYU Dataproc with YARN and HDFS: same results, in 43
minutes. The set-ups differ, so this is not a platform benchmark."

## 6. Hive SQL on the cluster (2 min, the run takes 12 s)

Switch to terminal 2.

```bash
docker compose run --rm app uv run python scripts/run_hive_queries.py
```

This runs the seven files in `hive/` (one query each) against the Hive tables that the full cluster run registered
(`lightsout.gold_crashes` and the others). The driver runs in the `app` container, and the work
runs on the two workers.

1. While it runs, show browser tab 2 (http://localhost:8080): one master, two workers with 2
   cores each, started with one `docker compose` command. When the run finishes, refresh. Under
   "Completed Applications", click the newest `lightsout-hive-queries`. Its "Executor Summary (2)"
   shows one executor on each worker. In the test run they took 21 and 18 tasks. (The live job
   page at :4040 exists only during the 12 seconds the run takes, so don't plan on showing it.)
2. Back in the terminal, scroll up and point at two or three of these queries. The output names
   each one by its file, `--- 01_day_vs_night_by_year.sql` and so on. End on Q6, which leads into
   the map. If asked to see the SQL, open the file in `hive/`: each one starts with the question
   it answers.

| Query | Point at |
|---|---|
| Q1: day vs night pedestrian crashes by year | Night has about 40% of pedestrian crashes but more pedestrian deaths than day in every year. In 2024: 75 killed at night against 37 by day. |
| Q3: how long dark-lamp complaints stay open | 22,744 closed *before* they were created and 67,728 within a day. This is why we never trust `closed_date` alone. These counts cover only complaints with coordinates; the 14% in the dashboard's datasets block counts all of them. |
| Q4: night pedestrian crashes during an outage, by borough | Brooklyn leads with 1,187. `NULL` means NYPD left the borough blank; the crash still has coordinates. |
| Q7: the effects table | The main ratio is 0.960 (0.870 to 1.056), the same 0.96 as on the dashboard, and every variant sits at about 1.0. |
| Q6: open complaints ranked by score | #1 is Essex St & Rivington St: 62nd in arrival order. #3 at Broome St & Essex St had been open 8 days when the data was pulled, and is 5,151st in arrival order. |

## 7. The map (2 min)

Back to the dashboard, the "Where to send crews first" block: the same top 10 as Q6.
Then switch to browser tab 3, http://localhost:8000/map.html.

1. The city view: blue cells are scored by nighttime pedestrian risk, darker for a higher
   score. Dots are the 400 top-ranked open complaints, darker for a higher rank.
2. Zoom in on the Lower East Side (Delancey St / Essex St). Click the dot at Essex St & Rivington
   St. The popup shows the score, days open, and rank 1 by score vs 62 by arrival.
3. In the panel at the top left, switch the layer from "Crash risk (the score)" to "Lamp outages"
   and back. Say: "The ranking comes from where pedestrians get hit at night, not from the outage
   itself, which is what the effect estimate told us."

After the session: `docker compose down`.

## If something fails

- **The dashboard charts don't load:** the page falls back to the report's images by itself.
  Carry on. If the page itself won't load, open https://simonewang02.github.io/lights-out/reports/dashboard.html.
- **The cluster won't start or the query run fails:** run the same SQL without Docker. It takes
  8 s on the full local tables:
  `uv run python scripts/run_hive_queries.py --conf conf/local.yaml`.
  Or show `presentation/hive_queries_local.txt`, the same output saved from a full run with the
  older single-file version, which numbers the queries from 0 (its statement 0 is Q1).
- **The map won't load:** open `reports/map.html` straight from the file system, or stay on the
  dashboard's map preview and top-10 table, or show `reports/figures/06_map_city.jpg`.
- **Short on time:** in part 2 skip the borough chart, in part 3 skip the event study, and in
  part 6 point at Q6 only. Keep parts 6 and 7: they show the Big Data side and the
  deliverable.

## Likely questions

- **Why is the effect null if darkness matters?** The data records when a complaint was *open*,
  not when the lamp was dark. Reports lag failures, and unreported dark nights count as "lit".
  Both pull the estimate toward 1.0. We can rule out a large effect of open complaints, not a
  small effect of dark lamps.
- **How do you know the pipeline isn't just broken?** The planted-effect test on synthetic data,
  plus planting effects in the real data: an expected 1.44 is measured as 1.44 (1.30 to 1.58).
  If asked to show it, run `uv run pytest tests/test_effect.py -v` (12 s, `3 passed`): a synthetic
  city of 469 cells with a planted effect of 1.5, which the estimator recovers within 0.08.
- **Why H3 and not ZIP codes or census tracts?** Equal-area cells about 66 m across are roughly a
  block, and the six neighbours give a footprint without a distance join.
- **Why divide by the day ratio?** A lamp can't matter in daylight. Anything else that changes
  while a complaint is open, like roadworks or traffic, shows up in the day ratio and cancels.
- **Why is it Big Data?** 2.3M crashes and 313k complaints, matched in space and time. The
  exposure table alone is 95.5M rows (cell by day or night period by window definition).
- **Why both Docker and Dataproc?** Docker gives everyone, graders included, the same cluster
  with one command and no account. It runs real executors, but on one machine with a shared
  folder instead of HDFS. Dataproc adds what Docker can't: HDFS spread over many nodes, YARN and
  a real Hive metastore, at full scale.
- **Why not just use the classifier?** Its top-10% lift is 3.3, against 3.1 for a one-line score
  that DOT could explain to the public. The gradient-boosted trees aren't even stable: they subsample
  each partition, so on the same code they scored 3.12 in Docker and 2.97 on Dataproc. Logistic regression and the
  score were identical on both.
- **Why was Dataproc 8 times slower than a laptop (43 min vs 5)?** The data is only about 1 GB, so
  overhead dominates. Every stage starts a new YARN application on a shared cluster, H3 cells
  were computed on the driver (`--h3-mode driver`), and Spark's default of 200 shuffle partitions
  is far more than 1 GB needs (Docker uses 16). We capped it at 4 executors to be fair to other
  users. We didn't measure these causes separately.

## Dataproc run (Simone or Yiyuchen; needs a NetID login)

This is the one full-scale run on NYU's cluster. The report needs its details. If your Dataproc
access no longer works, tell the team: the report then explains that the Docker cluster replaced
Dataproc.

1. In a terminal on the Dataproc master node (the browser SSH window is enough), get the code and
   the exact raw data from the GitHub release (169 MB). The README section "Running on NYU
   Dataproc" has the details.
   ```bash
   git clone https://github.com/SimoneWang02/lights-out.git && cd lights-out
   curl -L https://github.com/SimoneWang02/lights-out/releases/download/data-2026-11-17/lightsout_raw_2026-11-17.tar.gz | tar xz
   pip install --user astral h3 pyyaml folium matplotlib
   ```
2. Run stages 2 to 8, then the Hive queries.
   - `$(whoami)` is your cluster login, whose HDFS home is `/user/<login>`. On NYU's cluster that's
     `<netid>_nyu_edu`, not the bare NetID.
   - `nohup` keeps the run going if the browser window closes.
   - `--h3-mode driver` means only the driver needs `h3`.
   - The 4-executor cap keeps us from crowding the shared cluster, so the timings are for at most
     4 executors.
   ```bash
   export SPARK_SUBMIT_OPTS_EXTRA="--conf spark.dynamicAllocation.maxExecutors=4"
   nohup scripts/dataproc_submit.sh "$(whoami)" --h3-mode driver > dataproc_run.log 2>&1 &
   tail -f dataproc_run.log        # Ctrl-C stops watching, not the run
   # when the log ends with "done. Hive tables: ...", run the queries:
   spark-submit --deploy-mode client $SPARK_SUBMIT_OPTS_EXTRA --py-files lightsout.zip scripts/run_hive_queries.py --conf "conf/dataproc.$(whoami).yaml" 2>&1 | tee hive_run.log
   ```
3. Send back `dataproc_run.log` and `hive_run.log`, plus:
   - the cluster image and Spark version (`spark-submit --version`)
   - the number of worker nodes and their cores and memory (from the Dataproc page, or `yarn node -list`)
   - the `=== jobs/0N_*.py took N s ===` lines, which give the run time per stage
   - whether Q7 (`07_effect_estimates.sql`) in `hive_run.log` (the effects table) matches the numbers above
