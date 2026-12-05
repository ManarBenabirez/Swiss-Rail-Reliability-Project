# Swiss Rail Reliability

**DISS-DPA project, Fall 2026 – Claude Bernard Lyon 1 University**
Team: BENABIREZ Manar, MALKI Nada, MEFLAH Yousra

## Question

- **Overarching question:** which stations are both important for the Swiss rail network and often delayed, and can we see a disruption starting there in real time?
- **Part 1 (Volume):** which stations have the most delay, weighted by their importance, and how does punctuality change by hour, day of the week and canton?
- **Part 2 (Velocity):** which stations have abnormal delays right now, compared with their usual delay for the same weekday and hour (the Part 1 baseline)?

In Part 1, the importance of a station is measured with three numbers:
- **trains per day** (different trains that stop there),
- **number of lines** that stop there,
- **total delay per day** = average arrival delay × trains per day.

A train is **on time** if it arrives less than 3 minutes late (SBB definition).

## Data

| Dataset | What it contains | Size used | Link |
|---|---|---|---|
| **Ist-Daten v2** | one row per vehicle at one stop: planned and real arrival/departure times | 15 daily CSV files, 28 Sep – 12 Oct 2026, **9.32 GB**, 36,412,778 rows | https://opendata.swiss/en/dataset/ist-daten-v2 |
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

The stream gives the delay of every train when it arrives. Spark averages it per station every 30 minutes and compares it with the **Part 1 baseline** (`baseline_station_hour`: the usual delay per station, weekday and hour over the 15 days of Part 1, 28 Sep – 12 Oct 2026). A station is **abnormal** in a window when:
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

## Project structure

```
├── Dockerfile, docker-compose.yml, requirements.txt
├── run_pipeline.sh          runs steps 1 to 6
├── scripts/                 Part 1: download, first look, show a table
│                            Part 2: explore the API, producer, checks
├── src/                     Part 1: the pipeline (one script per step)
│                            Part 2: prepare_timetable, stream_job, export_part1_tables
├── part1_tables/            Part 1 baseline and stations, used by the stream (small)
├── stream_sample/           recorded live stream (1 h 32 min) for the replay mode
├── logs/                    output of the Part 2 experiments (runs A, B, B2, C, D)
├── notebooks/               Jupyter notebook to explore the results
└── docs/figures/            figure of the Part 2 analysis
```
