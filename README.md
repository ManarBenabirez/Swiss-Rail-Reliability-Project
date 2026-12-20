# Swiss Rail Reliability

**DISS-DPA project, Fall 2026 – Claude Bernard Lyon 1 University**
Team: BENABIREZ Manar, MALKI Nada, MEFLAH Yousra

## Question

- **Overarching question:** which stations are both important for the Swiss rail network and often delayed, and can we see a disruption starting there in real time?
- **Part 1 (Volume):** which stations have the most delay, weighted by their importance, and how does punctuality change by hour, day of the week and canton?
- **Part 2 (Velocity):** which stations have abnormal delays right now, compared with their usual delay for the same weekday and hour (the Part 1 baseline)?
- **Part 3 (Variety, graphs):** which stations hold the train network together, and do delays spread along its connections? Are the Part 1 weak points and the Part 2 abnormal stations at the centre of the network or at its edges?

In Part 1, the importance of a station is measured with three numbers:
- **trains per day** (different trains that stop there),
- **number of lines** that stop there,
- **total delay per day** = average arrival delay × trains per day.

A train is **on time** if it arrives less than 3 minutes late (SBB definition).

## Data

| Dataset | What it contains | Size used | Link |
|---|---|---|---|
| **Ist-Daten v2** | one row per vehicle at one stop: planned and real arrival/departure times | 14 daily CSV files, 28 Sep – 11 Oct 2026, **9.32 GB**, 36,412,778 rows | https://opendata.swiss/en/dataset/ist-daten-v2 |
| **Service Points v2** | official station list: ID, name, canton, coordinates | 157,737 rows (73,089 stations) | https://opendata.swiss/en/dataset/service-point-v2 |

- **Join:** on the station ID (`BPUIC` in Ist-Daten = `number` in Service Points).
- **Licence:** both datasets are published by opentransportdata.swiss under the opendata.swiss licence *"Open use. Must provide the source"* (https://opendata.swiss/terms-of-use#terms_by).
  Source: opentransportdata.swiss.
- **The data is not in this repository** (too big). The script `scripts/download_data.py` downloads it (see below).
- The online catalogue only keeps the most recent days. A copy of our raw files is on Kaggle: **https://www.kaggle.com/datasets/meflahyousra/swiss-rail-ist-daten-v2-28-sep-to-11-oct-2026**


## How to run

### 1. Requirements

- **Docker Desktop** (with Docker Compose). Nothing else: Python, Java and Spark are inside the Docker image.
- About **20 GB of free disk space** (raw CSV + Parquet tables).
- At least **8 GB of RAM**. Spark uses 4 GB by default. On an 8 GB laptop, create a file called `.env` next to `docker-compose.yml` with this line:
  ```
  SPARK_DRIVER_MEMORY=2g
  ```

### 2. Get the code

```
git clone https://github.com/ManarBenabirez/Swiss-Rail-Reliability-Project.git
cd Swiss-Rail-Reliability-Project
docker compose build
```

### 3. Get the data

Nothing to do: if `data/raw/` is empty, the pipeline (step 4) first downloads **our copy of the data from Kaggle** and puts it in the right folders. It can also be done alone:
```
docker compose run --rm pipeline python scripts/download_kaggle.py
```

Other option, from the official catalogue (only while it still has these days):
```
docker compose run --rm pipeline python scripts/download_data.py
```
Useful options: `--list` (days available online), `--days 1` (quick test with the most recent day).

Both scripts put the files here:
```
data/raw/istdaten/2026-09-28_IstDaten.csv   (one file per day)
data/raw/service_points/service_points.csv
```

### 4. Run the pipeline

```
docker compose run --rm pipeline
```

This downloads the data from Kaggle if needed, then runs the 6 steps one after the other (`run_pipeline.sh`) and stops at the first error.
You can also run one step alone, for example:
```
docker compose run --rm pipeline python src/02_clean.py
```

### 5. Look at the results

- The result tables are in `output/results/` and the charts in `output/figures/`.
- In **Jupyter** (after running the pipeline): `docker compose up jupyter`, open http://localhost:8888 and then `notebooks/explore_results.ipynb`.
- In the **terminal**, show any table:
  ```
  docker compose run --rm pipeline python scripts/show_table.py stops_clean 10 "station_name = 'Bern'"
  ```

## Pipeline steps

| Step | Script | What it does | Output |
|---|---|---|---|
| 0 | `scripts/download_data.py` | downloads the raw CSV files | `data/raw/` |
| 1 | `src/01_ingest.py` | reads the CSV with an explicit schema, converts the types, renames the columns | `data/parquet/stops_typed`, `stations_typed`, `output/ingestion_report.csv` |
| 2 | `src/01b_check_ingestion.py` | checks that Parquet = raw CSV (rows per day, types, sample rows) | PASS / FAIL on screen |
| 3 | `src/02a_profile.py` | measures the problems before cleaning (missing values, duplicates, outliers...) | `output/profile/*.csv` |
| 4 | `src/02_clean.py` | keeps Swiss train stops, removes duplicates and wrong rows, joins with the stations, computes the delay | `data/parquet/stops_clean`, `stations_clean`, `output/cleaning_report.csv` |
| 5 | `src/02b_check_stations_join.py` | checks the station list and the join (one row per station, canton coverage) | PASS / FAIL + `output/profile/join_*.csv` |
| 6 | `src/03_analyze.py` | answers the question with Spark SQL | `output/figures/*.png`|

## Results
- `output/figures/`: the 5 charts used in the report.

# Part 2 (Velocity): live delays

## Question

**Which stations have abnormal delays right now, compared with their usual delay for the same weekday and hour?**

The stream gives the delay of every train when it arrives. Spark averages it per station every 30 minutes and compares it with the **Part 1 baseline** (`baseline_station_hour`: the usual delay per station, weekday and hour over the 14 days of Part 1, 28 Sep – 11 Oct 2026). A station is **abnormal** in a window when:
- at least 2 trains arrived in the window,
- their average delay is at least **2 min above** the usual one,
- and the difference is at least **3 standard errors** (z ≥ 3): `z = (mean now − usual mean) / (usual std / √trains)`.

## Stream source

| | |
|---|---|
| **Live source** | GTFS-Realtime feed of Swiss public transport: https://api.opentransportdata.swiss/la/gtfs-rt (free API key, limit 5 calls/min) |
| **Timetable** | GTFS static timetable 2026: https://opendata.swiss/en/dataset/fahrplan-2026-gtfs2020 |
| **Licence** | opentransportdata.swiss terms of use, *"Open use. Must provide the source"*. Source: opentransportdata.swiss |
| **Event time** | `event_time` = planned arrival (timetable) + live delay (API), i.e. when the train really arrived |
| **Rate** | about 1,800 train arrivals per 15 minutes (≈ 2 per second) on a weekday morning |
| **Recorded sample** | `stream_sample/live_2026-12-02_1025.jsonl.gz`: 11,213 arrivals, Wed 2 Dec 2026 10:24–11:56 (**1 h 32 min**), 326 KB |
| **Modes** | **live** (calls the API every 30 s) or **replay** of the recorded sample at a chosen speed (`--speed 60` = 1 hour of data per minute) |

One Kafka message (JSON) per train arrival:

| Field | Example | Meaning |
|---|---|---|
| `event_time` | `2026-12-02T10:24:48+01:00` | when the train arrived (event time) |
| `source_time` | `2026-12-02T10:25:10+01:00` | when the API published it |
| `station_id` | `8509411` | station ID, same as Part 1 (`BPUIC`) |
| `stop_id`, `trip_id`, `service_date`, `stop_sequence` | | which train and which stop (used to remove duplicates) |
| `line`, `operator` | `IR35`, `11` | |
| `planned_time` | `2026-12-02T10:25:00+01:00` | planned arrival |
| `delay_sec` | `-12` | delay in seconds (negative = early) |

## Pipeline

```
 GTFS-RT API ──(every 30 s)──┐
 GTFS timetable (planned) ───┤  scripts/producer.py  ──►  Kafka topic          ──►  src/stream_job.py (Spark Structured Streaming)
 or recorded sample (replay) ┘  (live or replay)          train-stops (3 part.)      │
                                                                                     ├─ explicit JSON schema
                                                                                     ├─ cleaning: status per message, counts saved
                                                                                     ├─ watermark 3 min + duplicates removed
                                                                                     ├─ 30-min event-time windows per station
                                                                                     ├─ join Part 1 baseline (station, weekday, hour)
                                                                                     └─ Parquet sink, append mode, checkpoint
                                                                                          output/stream/results/
```

| Output (in `output/stream/`) | Content |
|---|---|
| `results/` | one row per station and 30-min window: trains, mean delay, usual delay, excess, z, `abnormal` |
| `cleaning_counts/` | number of messages per status (`ok`, `malformed`, `missing_field`, `no_station`, `unknown_station`, `bad_delay`, `bad_timestamp`) for each micro-batch |
| `rejected/` | the rejected messages, with their status |
| `checkpoints/` | Kafka offsets and state; a job restarted without `--reset` continues from here |

## How to run Part 2

Same Docker image as Part 1 (run `docker compose build` once). Use two terminals in the project folder.

**Before you start**
- Spark and Kafka together need about **6 GB of memory in Docker** (Docker Desktop → Settings → Resources). With less, create a file `.env` in the project folder containing `SPARK_DRIVER_MEMORY=2g`.
- The first start of the streaming job downloads the Spark–Kafka connector (about 1 min, internet needed). It is kept in `.ivy2/` for the next runs.

**The Part 1 data is not needed:** the two Part 1 tables used by the stream are in `part1_tables/` (made by `src/export_part1_tables.py`).

**1. Start Kafka** (empty)
```
docker compose rm -sf kafka
docker compose up -d kafka
```
Run these two lines again before each new experiment, so the job does not read the messages of the previous one.

**2. Start the streaming job** (terminal 1)
```
docker compose run --rm pipeline python src/stream_job.py --reset --run-seconds 300
```
- `--reset` deletes `output/stream/` (results and checkpoints) first. Without it, the job continues from its checkpoint.
- `--run-seconds N` stops after N seconds (0 = until Ctrl+C). At the end it prints a summary (cleaning counts, windows, rows dropped by the watermark).
- Other options: `--window "15 minutes"`, `--watermark "30 minutes"`, `--trigger "10 seconds"`.

**3a. Replay the recorded sample** (terminal 2), no API key needed
```
docker compose run --rm pipeline python scripts/producer.py --mode replay --speed 60
```
`--speed 60` sends the 92 minutes of data in about 1.5 min; `--speed 10` in about 9 min. By default the replay uses the 92-minute sample; to replay another recording, add `--file stream_sample/live_2026-12-04_2030.jsonl.gz` (the live run D).

**3b. Or use the live API** (terminal 2)
1. Get a free key on https://api-manager.opentransportdata.swiss (API "GTFS-RT") and put it in `.env` (this file is never committed):
   ```
   GTFS_RT_API_KEY=your-key
   ```
2. Download the newest timetable and keep the train stops of yesterday, today and tomorrow (once a day, 5–15 min).
   **The timetable must be the newest version:** trip IDs are renumbered in each version (published about twice a week), and with an older one most live trains are not found (we got 7 arrivals per call instead of about 60). The download script checks the catalogue and downloads a newer version when there is one; run `prepare_timetable.py` again after it.
   ```
   docker compose run --rm pipeline python scripts/explore_gtfs_static.py
   docker compose run --rm pipeline python src/prepare_timetable.py
   ```
3. Start the producer:
   ```
   docker compose run --rm pipeline python scripts/producer.py --mode live --minutes 20
   ```
   It also records what it sends in `stream_sample/live_<date>_<time>.jsonl.gz`, which can be replayed later with `--file`.

**4. Look at the results**
```
docker compose run --rm pipeline python scripts/check_join.py
```
Prints the totals (windows, abnormal, windows written twice), the baseline coverage and the 10 most abnormal stations.
```
docker compose run --rm pipeline python scripts/analyze_stream.py
```
After a replay of the recorded sample: the abnormal stations per 30-min slot (evolution over time) and per line, and the figure `docs/figures/part2_abnormal.png`.
`scripts/check_sample.py` gives the statistics of the recorded sample (time span, rate, delay between the event and the API).

## Experiments

All logs are in `logs/`. Each run starts with an empty Kafka (step 1).

| Run | What | Producer | Job | Result |
|---|---|---|---|---|
| **A** | normal replay | `--mode replay --speed 60` | `--reset` | 11,213 messages, 3,256 windows, 32 abnormal |
| **B** | late data, 3-min watermark | `--mode replay --speed 10 --late-fraction 0.05 --late-minutes 20 --duplicate-fraction 0.02 --malformed-fraction 0.01` | `--reset --run-seconds 900` | 581 late → 511 dropped by the watermark; 99 malformed rejected; 221 duplicates removed; 31 abnormal, same top 10 |
| **B2** | same, 30-min watermark | same as B | `--reset --watermark "30 minutes" --run-seconds 900` | 0 dropped, but only 1,873 windows written by the end (results come 30 min later) |
| **C** | stop and restart | `--mode replay --speed 10` | 1) `--reset --run-seconds 90` 2) again **without** `--reset` | the restarted job continues at batch 5; total 11,213 messages and 3,256 windows, 32 abnormal, 0 windows written twice: same as A |
| **D** | live API, Fri 4 Dec 2026 20:30–20:50 | `--mode live --minutes 20` | `--reset --window "15 minutes" --run-seconds 1500` | 40 API calls, 2,285 arrivals (≈ 2/s), 97.6% ok; 1,035 windows, 4 abnormal (Grenchen Nord, Grenchen Süd, La Chaux-de-Fonds, Staad SG); recording: `stream_sample/live_2026-12-04_2030.jsonl.gz` |

For B, start the job first and the producer when the job prints `Running`: if all the data arrives in the first batch, nothing can be late.

## Part 2 files

| File | What it does |
|---|---|
| `scripts/explore_gtfs_rt.py` | calls the live API once and saves the answer (first look at the feed) |
| `scripts/explore_gtfs_static.py` | downloads the newest GTFS timetable (if not already there) and checks that its trips and stops match the live feed |
| `scripts/check_live_match.py` | follows the trains of a saved live answer through the timetable matching (trip, day, stop) and counts how many just arrived |
| `src/prepare_timetable.py` | keeps the planned train stops of the chosen days (Spark) → `data/gtfs/rail_stop_times/` |
| `scripts/producer.py` | live or replay producer → Kafka; can inject late, duplicated and malformed messages |
| `src/stream_test_kafka.py` | minimal test: Spark reads Kafka and prints the messages |
| `src/stream_job.py` | the streaming job (cleaning, watermark, windows, baseline join, Parquet sink) |
| `src/export_part1_tables.py` | copies the two Part 1 tables needed by the stream into `part1_tables/` |
| `scripts/check_sample.py`, `check_tails.py` | statistics of the recorded sample (rate, event → API gap, delays) |
| `scripts/check_station_ids.py` | timetable stops without a Part 1 station ID (foreign stops) |
| `scripts/check_join.py` | results of a run: totals, baseline coverage, most abnormal stations |
| `scripts/analyze_stream.py` | abnormal stations over time and by line (uses the line of every train in the recording), figure for the report |

# Part 3 (Variety): the station graph

## Question

- **Overarching question (unchanged):** which stations are both important for the Swiss rail network and often delayed, and can we see a disruption starting there in real time?
- **Part 3 sub-question:** which stations hold the train network together, and do delays spread along its connections? Are the Part 1 weak points and the Part 2 abnormal stations at the centre of the network or at its edges?

Only a graph can answer this: centrality, communities, "which station cuts the network" and "is a station late when the stations before it are late" all depend on **how stations are connected**, not only on their own numbers.

## Graph model

| Element | What it is | Where it comes from |
|---|---|---|
| **Vertex** | one Swiss train station, `id` = 7-digit station ID (same IDs as Part 1 and Part 2) | stations in `data/parquet/stops_clean` (Part 1) |
| vertex attributes | `name`, `canton`, `lon`, `lat` | `stations_clean` (Part 1, Service Points); name from Ist-Daten if missing |
| | `trains_per_day`, `lines`, `measured`, `avg_delay_min`, `punctual_pct`, `total_delay_min_per_day`, `part1_ranked`, `part1_delay_rank` | the Part 1 station query (`Q_STATIONS` in `03_analyze.py`), reused as is |
| **Edge** A → B | a train stops at A and its **next** stop is B. All the trains from A to B in the 14 days = **one** edge | train runs rebuilt from `stops_typed` (Part 1), ordered by planned time |
| edge attributes | `n_trains`, `trains_per_day` (= weight), `n_lines`, `lines`, `travel_min` (median planned time), `distance_km`, `speed_kmh` | the train runs + vertex coordinates |
| | `dst_delay_mean`, `delay_added_mean` (arrival delay at B − departure delay at A, same train), `n_src_late`, `n_late_after_late`, `p_late_after_late`, and the same for trains that left A on time (`n_src_on_time`, `p_late_after_on_time`) | measured delays only (`REAL`), same limits as Part 1 (−10 to 180 min) |

- **Directed** (trains run in one direction; the delay added from A to B is not the same as from B to A), **weighted** by trains per day.
- **Time period:** the 14 days of Part 1 (28 Sep – 11 Oct 2026).
- **One kind of vertex and one kind of edge**, so no label column is needed.
- Why the edges are built from `stops_typed` and not `stops_clean`: `stops_clean` has no foreign stops, so a train Basel → (Germany) → Schaffhausen would create a false edge Basel → Schaffhausen. We keep the foreign stops to build the runs, then remove the edges that touch them (dangling edges).

## Pipeline

```
Part 1 tables (data/parquet)            04_graph_build.py                                  05_graph_analyze.py
 stops_typed ──> train runs ──> stop pairs ──> structural cleaning ──> GraphFrame ──> degrees, motifs, components,
 stops_clean ──> stations + Part 1 numbers ──> quality rules R1-R3      (part3_graph/)   PageRank, label propagation,
 stations_clean ─┘                                                                       delay spreading, sensitivity
                                                         Part 2 abnormal windows ─────> link with Part 2
                                                         (part2_tables/abnormal_windows.csv)
```

## How to run Part 3

Everything runs in Docker; GraphFrames is installed in the image (Python package `graphframes-py` and JVM package `io.graphframes:graphframes-spark4_2.13:0.10.1`, the build for Spark 4.0, downloaded from Maven Central into `.ivy2/` the first time, about 1 MB).

**Before you start**
- If you already built the image for Part 1 or 2, build it again once: `requirements.txt` changed.
  ```
  docker compose build
  ```
- **Memory:** give Docker at least **6 GB** (Docker Desktop → Settings → Resources; on Windows with WSL 2, a file `%USERPROFILE%\.wslconfig` with `[wsl2]` and `memory=6GB`, then `wsl --shutdown`), and do not set `SPARK_DRIVER_MEMORY=2g` in `.env` for Part 3. The weighted PageRank uses one edge per train (about 2 million edges): with less memory it still works but can take more than an hour.

**Option A: quick test, without the Part 1 data (recommended)**

The graph built from the Part 1 tables is saved in `part3_graph/` (in Git), so the analysis runs directly on it:
```
docker compose run --rm pipeline bash run_graph.sh
```
The first line says `=== 1/2 No Part 1 tables in data/parquet: using the graph saved in part3_graph/ ===`.
About 15–20 minutes; add `--no-sensitivity` at the end to skip the sensitivity analysis (about 5 minutes):
```
docker compose run --rm pipeline bash run_graph.sh --no-sensitivity
```

**Option B: full pipeline, from the Part 1 tables**

Run Part 1 first (`docker compose run --rm pipeline`, see "How to run" above), then the same command:
```
docker compose run --rm pipeline bash run_graph.sh
```
The first line says `=== 1/2 Build the graph from the Part 1 tables ===`: `04_graph_build.py` rebuilds `part3_graph/` (a few minutes), then `05_graph_analyze.py` analyses it.

**What you should see**
- At the start: `Graph: 1,614 stations, 4,138 directed edges, 14 days`; at the end: `Done. Results are in output/graph/ and output/figures/`.
- The result tables in `output/graph/` (e.g. `graph_size.csv`, `07_pagerank.csv`, `10_delay_spreading.csv`) and the charts `output/figures/fig6_graph_map.png`, `fig7_degree_distribution.png`, `fig8_pagerank_vs_delay.png`. They replace the versions in the repository, with the same numbers.
- A step can print nothing for several minutes (PageRank, sensitivity): it is still running.

The link with Part 2 uses `part2_tables/abnormal_windows.csv` (the 32 abnormal windows of the replay, made by `scripts/export_part2_results.py`). If `output/stream/results` exists because a Part 2 run was just made, that run is used instead: run the normal replay (Run A) to get the same 32 windows.

If you cannot download from Maven (no internet), put the GraphFrames JAR in Spark's classpath yourself and run with `GRAPHFRAMES_PACKAGE=` (empty) to skip the download.

## Steps and choices

**Structural cleaning** (`output/graph/graph_build_report.csv`, every step counted):

| Step | Problem | Choice |
|---|---|---|
| 1 | self-loops: next stop = same station (a 9-digit platform ID that is the same station once normalised) | removed: no movement in the network |
| 2 | dangling edges: source or destination is not a vertex (foreign stations) | removed |
| 3 | negative travel time (stops in the wrong order) | removed |
| 3b | no travel time: A has no planned departure (the run ends at A) or B no planned arrival (a run starts at B), so two runs share a trip ID and no train goes from A to B | removed |
| 4 | parallel records: many trains between the same two stations | aggregated into one edge, weight = trains per day |
| 6 | weak edges: fewer than **1 train a day** on average (diversions, special and empty runs) | removed; effect shown in the sensitivity analysis |
| 7 | isolated vertices (no edge left) | removed |
| 8 | small components (< 10 stations) | kept and reported: they are real separate networks (a line with its own station IDs) |

**Data quality rules** (graph entity dependencies; violations found with motif queries, repaired with the repair model; `output/graph/quality_rules.csv`):

| Rule | Pattern and condition ⇒ consequence | Repair |
|---|---|---|
| R1 same place = same station | `(a)-[e]->(b)`, distance(a, b) < 50 m, a.id ≠ b.id ⇒ a.id = b.id | **merge vertices** (the one with fewer stops into the other), then rebuild the edges |
| R2 canton from neighbours | `(a)-[e]->(b)` or `(b)-[e]->(a)`, a.canton missing, b.canton known ⇒ a.canton = b.canton | **change the property value** when all the neighbours agree; otherwise left missing (border between cantons) |
| R3 coordinates fit the travel time | `(a)-[e]->(b)`, distance(a, b) / travel time > 250 km/h ⇒ violation | **change the property value**: coordinates set to NULL when *all* the edges of the station are impossible |

**Algorithms and parameters** (`05_graph_analyze.py`):

| What | How | Why |
|---|---|---|
| Degrees | `inDegrees`, `outDegrees`, distinct neighbours, `triangleCount` | junctions (≥ 3 neighbours) vs stations on a line (2) |
| Motifs | reciprocal `(a)-[e1]->(b); (b)-[e2]->(a)`, one-way `(a)-[e]->(b); !(b)-[]->(a)`, express `(a)-[e1]->(b); (b)-[e2]->(c); (a)-[e3]->(c)`, kept only if b is on the way (a → b → c at most 20 % longer than a → c) and a → c is not slower | lines run both ways; express trains skip stations (without the two conditions, two different routes would also match) |
| Components | `connectedComponents` (direction ignored); then **every** station of the main component is removed in turn (search in Python, a fraction of a second each) and the 10 largest cuts are checked again with GraphFrames `connectedComponents` | separate networks; stations whose stop would cut others off (one GraphFrames job per station would take hours) |
| PageRank, weighted | built-in `pageRank` on **one parallel edge per train** | GraphFrames' PageRank ignores edge weights but counts parallel edges, so a walker leaves A by A → B with probability trains(A→B) / trains(A→*) |
| PageRank, unweighted | built-in `pageRank` on one edge per pair | structure only; compared with the weighted one |
| Reset probability | 1 / mean number of moves of a train run (stops − 1, from the data) | the random walker behaves like a passenger on a train: it rides one train run on average, then jumps to a random station |
| Communities | `labelPropagation`, 10 iterations | groups of stations that mostly exchange trains; compared with cantons (LPA ignores weights: the weak edges are already removed) |
| Delay spreading | `aggregateMessages`: mean delay of the stations just before each station, weighted by trains; Spearman with its own delay (and with the stations just after), compared with two null models of 999 shuffles: delays shuffled between all stations, and only within each canton | if the correlation is above both, delays follow the connections, and not only the region (some cantons are late everywhere) |
| | per edge: P(late at B ∣ the train left A late) vs P(late at B ∣ it left A on time), same edges and trains | the same train carries its delay to the next station |

**Sensitivity** (`output/graph/17_sensitivity_threshold.csv`): weak-edge threshold 0, 1 and 5 trains a day (vertices, edges, components, top-10 PageRank), and weighted vs unweighted PageRank.

**Size and scale:** a few thousand vertices and edges fit easily on one machine; the graph itself does not need a distributed engine. Spark is useful **before** the graph: rebuilding the train runs reads millions of stops (scale-out), and the same code would run on a cluster for a longer period or for all of public transport.

## Part 3 files

| File | What it does |
|---|---|
| `run_graph.sh` | runs steps 4 and 5 |
| `src/graph_common.py` | Spark session with GraphFrames, paths, distance function |
| `src/04_graph_build.py` | builds vertices and edges from the Part 1 tables, structural cleaning, quality rules R1–R3 |
| `src/05_graph_analyze.py` | degrees, motifs, components, PageRank, communities, delay spreading, links with Parts 1 and 2, sensitivity, figures |
| `scripts/export_part2_results.py` | copies the abnormal windows of the last Part 2 run into `part2_tables/` |
| `part3_graph/` | the built graph: `vertices.parquet`, `edges.parquet` (final), `vertices_all`, `edges_all` (before steps 6–7, for the sensitivity analysis), `graph_meta.json` |
| `output/graph/*.csv` | result tables (size, motifs, components, PageRank, cut stations, communities, delay spreading, links, sensitivity) |
| `output/figures/fig6_graph_map.png`, `fig7_degree_distribution.png`, `fig8_pagerank_vs_delay.png` | figures for the report |


## Project structure

```
├── Dockerfile, docker-compose.yml, requirements.txt
├── run_pipeline.sh          runs steps 1 to 6 (Part 1)
├── run_graph.sh             runs steps 4 and 5 of Part 3 (graph)
├── scripts/                 Part 1: download, first look, show a table
│                            Part 2: explore the API, producer, checks
│                            Part 3: export_part2_results
├── src/                     Part 1: the pipeline (one script per step)
│                            Part 2: prepare_timetable, stream_job, export_part1_tables
│                            Part 3: graph_common, 04_graph_build, 05_graph_analyze
├── part1_tables/            Part 1 baseline and stations, used by the stream (small)
├── part2_tables/            Part 2 abnormal windows, used by the graph analysis (small)
├── part3_graph/             the built station graph (vertices and edges, small)
├── stream_sample/           recorded live stream (1 h 32 min) for the replay mode
├── logs/                    output of the Part 2 experiments (runs A, B, B2, C, D)
├── notebooks/               Jupyter notebook to explore the results
└── docs/figures/            figure of the Part 2 analysis
```
