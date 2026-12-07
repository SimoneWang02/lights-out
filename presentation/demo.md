# Demo script

The session is 15 minutes: about 10 minutes of slides (`lights-out.pptx`, with speaker notes on
every slide), then this 5-minute live demo on slide 11. Everything runs on one laptop. The Spark
cluster in Docker (a master and two workers) runs the SQL step against the full results; the
tests and the map run directly on the laptop. Nothing is downloaded or recomputed live.

## Before the session

Do this the morning of the demo and again 10 minutes before it.

- [ ] `git pull`. Check that `data/docker/gold`, `data/docker/out` (the full run on the Docker
      cluster), `metastore_db/` (its Hive tables) and `reports/map.html` exist. The data isn't in
      git, so only the laptop that ran the pipeline can do the demo.
- [ ] `uv run pytest -q`: every test passes.
- [ ] Docker Desktop is running. Start the cluster and leave it up:
      `docker compose up -d spark-master spark-worker-1 spark-worker-2`
- [ ] Browser tab 1: http://localhost:8080. Both workers show as ALIVE.
- [ ] Terminal 1, the map server. Leave it running:
      `uv run python -m http.server 8000 --bind 127.0.0.1 --directory reports`
- [ ] Browser tab 2: http://localhost:8000/map.html. The street map needs internet. Without it, the
      hexagons and dots still show, on a blank background.
- [ ] Terminal 2, in the repo root: font at least 18 pt, window wide enough that the query
      tables don't wrap (about 140 columns).
- [ ] Close other heavy apps. The cluster and its driver need about 8 GB.
- [ ] Do a dry run of steps 1 and 3, so the image and the uv cache are warm. Each run of step 3
      adds one more `lightsout-hive-queries` to Completed Applications; in the demo, click the
      newest one.

## 1. The planted-effect test (about 1 min, the run takes 12 s)

```bash
uv run pytest tests/test_effect.py -v
```

Expected output: `3 passed`.

Say: "Before we trust a null result, we check that the estimator can find a real effect. This test
builds a synthetic city of 469 cells over two years. It adds the confounders we worry about: busy
blocks get more outages, winter has more outages and darker evenings, and an open complaint raises
crashes around the clock, like roadworks would. It then plants a lighting effect of 1.5. The
estimator recovers 1.5 within 0.08. With nothing planted, it recovers 1.0. A naive comparison
that ignores place and season is off by more than 15%."

## 2. The Spark cluster (about 30 s)

Switch to browser tab 1, http://localhost:8080.

Say: "This is a Spark standalone cluster: one master and two workers, each with 2 cores, started
with one `docker compose` command from the same image we all develop in. Anyone can rerun our
pipeline on it without a cluster account. On the full data, all of stages 2 to 8 take about
5 minutes here. We ran the same jobs once on NYU Dataproc with YARN and HDFS: same results, in
43 minutes."

## 3. Hive SQL on the cluster (about 2 min, the run takes 12 s)

```bash
docker compose run --rm app uv run python scripts/run_hive_queries.py
```

This runs `hive/queries.sql` against the Hive tables that the full cluster run registered
(`lightsout.gold_crashes` and the others). The driver runs in the `app` container, and the work
runs on the two workers.

1. When it finishes, go to browser tab 1 (http://localhost:8080) and refresh. Under "Completed
   Applications", click `lightsout-hive-queries`. Its "Executor Summary (2)" shows one executor on
   each worker. In the test run they took 21 and 18 tasks. (The live job page at :4040 exists only
   during the 12 seconds the run takes, so don't plan on showing it.)
2. Back in the terminal, scroll up and point at these statements. The numbers are the ones the
   output prints; statement 0 is `USE lightsout`.

| Statement | Point at |
|---|---|
| 1: day vs night pedestrian crashes by year | Night has about 40% of pedestrian crashes but more pedestrian deaths than day in every year. In 2024: 75 killed at night against 37 by day. |
| 3: how long dark-lamp complaints stay open | 22,744 closed *before* they were created and 67,728 within a day. This is why we never trust `closed_date` alone. These counts cover only complaints with coordinates; the 14% on slide 3 counts all of them. |
| 4: night pedestrian crashes during an outage, by borough | Brooklyn leads with 1,187. `NULL` means NYPD left the borough blank; the crash still has coordinates. |
| 6: open complaints ranked by score | #1 is Essex St & Rivington St: 62nd in arrival order. #3 at Broome St & Essex St had been open 8 days when the data was pulled, and is 5,151st in arrival order. |
| 7: the effects table | The main ratio is 0.960 (0.870 to 1.056), and every variant sits at about 1.0. |

## 4. The map (about 1.5 min)

Switch to browser tab 2, http://localhost:8000/map.html.

1. The city view: purple hexagons are where nighttime pedestrian risk and outage nights overlap.
   Black dots are the 400 top-ranked open complaints.
2. Zoom in on the Lower East Side (Delancey St / Essex St). Click the dot at Essex St & Rivington
   St. The popup shows the score, days open, and rank 1 by score vs 62 by arrival.
3. In the top-right panel, switch on "Night pedestrian crashes" and then "Nights with a lamp
   reported out". Say: "The ranking comes from where pedestrians get hit at night, not from the outage
   itself, which is what the effect estimate told us."

After the session: `docker compose down`.

## If something fails

- **The cluster won't start or the query run fails:** run the same SQL without Docker. It takes
  8 s on the full local tables:
  `uv run python scripts/run_hive_queries.py --conf conf/local.yaml`.
  Or show `presentation/hive_queries_local.txt`, the same output saved from a full run.
  Without Hive there's no `USE` statement, so the local output numbers each statement one lower
  than the table in step 3.
- **The map won't load:** open `reports/map.html` straight from the file system, or show slide
  11's screenshot and `reports/figures/06_map_city.jpg`.
- **Short on time:** skip step 1 and keep steps 2–4. Those show the Big Data side and the
  deliverable.

## Likely questions

- **Why is the effect null if darkness matters?** The data records when a complaint was *open*,
  not when the lamp was dark. Reports lag failures, and unreported dark nights count as "lit".
  Both pull the estimate toward 1.0. We can rule out a large effect of open complaints, not a
  small effect of dark lamps.
- **How do you know the pipeline isn't just broken?** The planted-effect test on synthetic data,
  plus planting effects in the real data: an expected 1.44 is measured as 1.44 (1.30 to 1.58).
- **Why H3 and not ZIP codes or census tracts?** Equal-area cells about 66 m across are roughly a
  block, and the six neighbours give a footprint without a distance join.
- **Why divide by the day ratio?** A lamp can't matter in daylight. Anything else that changes
  while a complaint is open, like roadworks or traffic, shows up in the day ratio and cancels.
- **Why is it Big Data?** 2.3M crashes × 313k complaints, matched in space and time. The
  exposure table alone is 96M rows (cell × day/night period × window definition).
- **Why both Docker and Dataproc?** Docker gives everyone, graders included, the same cluster
  with one command and no account. It runs real executors, but on one machine with a shared
  folder instead of HDFS. Dataproc adds what Docker can't: HDFS spread over many nodes, YARN and
  a real Hive metastore, at full scale.
- **Why not just use the classifier?** Its top-10% lift is 3.3, against 3.1 for a one-line score
  that DOT could explain to the public. The gradient-boosted trees aren't even stable: they subsample
  each partition, so on the same code they scored 3.12 in Docker and 2.97 on Dataproc. Logistic regression and the
  score were identical on both.
- **Why was Dataproc 8× slower than a laptop (43 min vs 5)?** The data is only about 1 GB, so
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
2. Run stages 2–8, then the Hive queries.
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
   - whether statement 7 in `hive_run.log` (the effects table) matches the numbers above
