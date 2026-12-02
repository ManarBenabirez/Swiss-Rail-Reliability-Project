"""
Part 2 - streaming job: which stations are more delayed right now than usual?

  Kafka topic train-stops
    -> parse JSON with an explicit schema
    -> cleaning: every message gets a status (ok / malformed / missing_field / no_station /
       unknown_station / bad_delay / bad_timestamp); the counts per status are saved,
       the rejected messages are kept in a side table
    -> watermark on event time + deduplication (state is dropped after the watermark)
    -> tumbling event-time window per station (mean delay, number of arrivals)
    -> join with the Part 1 baseline (mean/std delay per station, weekday, hour)
    -> Parquet sink (append mode) with a checkpoint

Two streaming queries run at the same time:
  quality  every message -> counts per status + rejected messages
  main     only status ok -> dedup -> windows -> join baseline -> results

  docker compose run --rm pipeline python src/stream_job.py --reset --run-seconds 240
  (restart from the checkpoint: run it again WITHOUT --reset)
"""
import argparse
import shutil
import time
from pathlib import Path

from pyspark.sql import SparkSession, functions as F, types as T

ROOT = Path(__file__).resolve().parents[1]
# Part 1 tables: the small copies in part1_tables/ (in Git), or the full Part 1 output if present
PART1 = ROOT / "part1_tables"
OUT = ROOT / "output" / "stream"
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1"   # same version as PySpark

# ---- design parameters (explained in the report) ---------------------------------------
WATERMARK = "3 minutes"       # default; measured gap source - event: 99.9% < 160 s, max 166 s
MIN_BASELINE_N = 5           # baseline cells with fewer observations are not used
MIN_EVENTS = 2                # arrivals needed in a window to judge a station
MIN_EXCESS_MIN = 2.0          # abnormal: window mean at least 2 min above the usual mean ...
MIN_Z = 3.0                   # ... and at least 3 standard errors above it
DELAY_MIN_SEC, DELAY_MAX_SEC = -600, 7200      # outside = impossible value
FUTURE_TOLERANCE_SEC, PAST_TOLERANCE_SEC = 60, 3600   # event_time versus source_time
# Weekday encoding of the baseline. Spark dayofweek: 1 = Sunday ... 7 = Saturday.
# If Part 1 used another encoding, change weekday_of() below (see README / chat).
def weekday_of(ts_col):
    return F.dayofweek(ts_col)

SCHEMA = T.StructType([
    T.StructField("event_time", T.StringType()),
    T.StructField("source_time", T.StringType()),
    T.StructField("station_id", T.LongType()),
    T.StructField("stop_id", T.StringType()),
    T.StructField("trip_id", T.StringType()),
    T.StructField("service_date", T.StringType()),
    T.StructField("stop_sequence", T.IntegerType()),
    T.StructField("line", T.StringType()),
    T.StructField("operator", T.StringType()),
    T.StructField("planned_time", T.StringType()),
    T.StructField("delay_sec", T.IntegerType()),
    T.StructField("_corrupt_record", T.StringType()),   # filled by from_json when the text is not valid JSON
])


def part1(name):
    small = PART1 / f"{name}.parquet"
    return str(small if small.exists() else ROOT / "data" / "parquet" / name)


def get_spark(args):
    b = (SparkSession.builder.appName("stream_job").master("local[*]")
         .config("spark.driver.memory", args.driver_memory)
         .config("spark.sql.shuffle.partitions", "8")       # default 200 is far too many here
         .config("spark.sql.session.timeZone", "Europe/Zurich")
         .config("spark.ui.showConsoleProgress", "false"))
    if not args.input_dir:
        b = b.config("spark.jars.packages", KAFKA_PACKAGE).config("spark.jars.ivy", str(ROOT / ".ivy2"))
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def read_raw(spark, args):
    """One column 'value' (string) per message."""
    if args.input_dir:       # test mode without Kafka: text files, one JSON message per line
        return spark.readStream.format("text").option("maxFilesPerTrigger", 1).load(args.input_dir)
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", args.kafka)
            .option("subscribe", args.topic)
            .option("startingOffsets", "earliest")      # only used on the first run; later runs use the checkpoint
            .option("failOnDataLoss", "false")
            .load().selectExpr("CAST(value AS STRING) AS value"))


def parse_and_tag(spark, args):
    """Parse the JSON and give every message a cleaning status."""
    stations = (spark.read.parquet(part1("stations_clean"))
                .select("station_id", "station_name", "canton").dropDuplicates(["station_id"])
                .withColumn("known_station", F.lit(True)))
    raw = read_raw(spark, args)
    p = raw.select("value", F.from_json("value", SCHEMA).alias("m"))
    df = p.select(
        "value",
        (F.col("m").isNull() | F.col("m._corrupt_record").isNotNull()).alias("is_malformed"),
        F.col("m.event_time").try_cast("timestamp").alias("event_ts"),
        F.col("m.source_time").try_cast("timestamp").alias("source_ts"),
        F.col("m.station_id").alias("station_id"),
        F.col("m.trip_id").alias("trip_id"),
        F.col("m.service_date").alias("service_date"),
        F.col("m.stop_sequence").alias("stop_sequence"),
        F.col("m.line").alias("line"),
        F.col("m.delay_sec").alias("delay_sec"))
    df = df.join(F.broadcast(stations), "station_id", "left")     # stream-static join

    gap = F.col("event_ts").cast("long") - F.col("source_ts").cast("long")      # seconds
    status = (F.when(F.col("is_malformed"), "malformed")
              .when(F.col("event_ts").isNull() | F.col("source_ts").isNull() | F.col("trip_id").isNull()
                    | F.col("service_date").isNull() | F.col("stop_sequence").isNull()
                    | F.col("delay_sec").isNull(), "missing_field")
              .when(F.col("station_id").isNull(), "no_station")           # foreign stops
              .when(F.col("known_station").isNull(), "unknown_station")   # not in Part 1 stations
              .when(~F.col("delay_sec").between(DELAY_MIN_SEC, DELAY_MAX_SEC), "bad_delay")
              .when((gap > FUTURE_TOLERANCE_SEC) | (gap < -PAST_TOLERANCE_SEC), "bad_timestamp")
              .otherwise("ok"))
    return df.withColumn("status", status)


def start_quality(df, args):
    """Counts per status and the rejected messages, written by every micro-batch."""
    def handle(batch, batch_id):
        batch.persist()
        (batch.groupBy("status").count().withColumn("batch_id", F.lit(batch_id))
         .write.mode("append").option("header", True).csv(str(OUT / "cleaning_counts")))
        (batch.filter(F.col("status") != "ok").select("status", "value")
         .withColumn("batch_id", F.lit(batch_id))
         .write.mode("append").parquet(str(OUT / "rejected")))
        batch.unpersist()
    return (df.writeStream.foreachBatch(handle)
            .option("checkpointLocation", str(OUT / "checkpoints" / "quality"))
            .trigger(processingTime=args.trigger).queryName("quality").start())


def start_main(spark, df, args):
    clean = df.filter(F.col("status") == "ok").select(
        "station_id", "station_name", "canton", "trip_id", "service_date", "stop_sequence",
        "line", "event_ts", "delay_sec")

    # watermark first, then deduplication: the state of already seen keys is dropped once the
    # watermark has passed them, so it does not grow forever
    clean = (clean.withWatermark("event_ts", args.watermark)
             .dropDuplicatesWithinWatermark(["service_date", "trip_id", "stop_sequence"]))

    win = (clean.groupBy(F.window("event_ts", args.window), "station_id")
           .agg(F.count("*").alias("n_events"),
                F.round(F.avg("delay_sec") / 60, 2).alias("mean_delay_min"),
                F.round(F.max("delay_sec") / 60, 2).alias("max_delay_min"),
                F.sum((F.col("delay_sec") >= 180).cast("int")).alias("n_late_3min")))
    win = (win.withColumn("window_start", F.col("window.start")).withColumn("window_end", F.col("window.end"))
           .withColumn("weekday", weekday_of(F.col("window.start"))).withColumn("hour", F.hour("window.start"))
           .drop("window"))

    baseline = (spark.read.parquet(part1("baseline_station_hour"))
                .filter(F.col("measured") >= MIN_BASELINE_N)
                .select("station_id", "weekday", "hour",
                        F.col("mean_delay_min").alias("usual_mean_min"),
                        F.col("std_delay_min").alias("usual_std_min"),
                        F.col("measured").alias("usual_n")))
    names = (spark.read.parquet(part1("stations_clean"))
             .select("station_id", "station_name", "canton").dropDuplicates(["station_id"]))

    res = win.join(F.broadcast(baseline), ["station_id", "weekday", "hour"], "left")
    res = res.join(F.broadcast(names), "station_id", "left")
    se = F.greatest(F.col("usual_std_min"), F.lit(0.5)) / F.sqrt(F.col("n_events"))
    res = (res.withColumn("excess_min", F.round(F.col("mean_delay_min") - F.col("usual_mean_min"), 2))
              .withColumn("z", F.round(F.col("excess_min") / se, 2))
              .withColumn("abnormal", (F.col("n_events") >= MIN_EVENTS) & (F.col("excess_min") >= MIN_EXCESS_MIN)
                                      & (F.col("z") >= MIN_Z))
              .select("window_start", "window_end", "station_id", "station_name", "canton", "n_events",
                      "mean_delay_min", "max_delay_min", "n_late_3min", "usual_mean_min", "usual_std_min",
                      "usual_n", "excess_min", "z", "abnormal"))

    # append: a window is written once, when the watermark has passed its end (final result)
    return (res.writeStream.outputMode("append").format("parquet")
            .option("path", str(OUT / "results"))
            .option("checkpointLocation", str(OUT / "checkpoints" / "main"))
            .trigger(processingTime=args.trigger).queryName("main").start())


def summary(spark, dropped):
    print("\n================ SUMMARY ================")
    try:
        c = spark.read.option("header", True).csv(str(OUT / "cleaning_counts"))
        t = c.groupBy("status").agg(F.sum(F.col("count").cast("long")).alias("rows")).orderBy(F.desc("rows"))
        total = t.agg(F.sum("rows")).first()[0]
        print("Cleaning (all messages read in this checkpoint's lifetime):")
        for r in t.collect():
            print(f"  {r['status']:<16}{r['rows']:>10,}  {100 * r['rows'] / total:5.1f}%")
        print(f"  {'TOTAL':<16}{total:>10,}")
    except Exception as e:                      # nothing written yet
        print("No cleaning counts yet:", str(e).splitlines()[0])
    try:
        r = spark.read.parquet(str(OUT / "results"))
        print(f"\nWindows written: {r.count():,}  | events in them: {r.agg(F.sum('n_events')).first()[0]:,}"
              f"  | with a baseline: {r.filter('usual_mean_min is not null').count():,}"
              f"  | abnormal: {r.filter('abnormal').count():,}")
        twice = r.groupBy("station_id", "window_start").count().filter("count > 1").count()
        print(f"Windows written more than once: {twice}")
    except Exception as e:
        print("No results yet (a window is written only after the watermark passes its end).")
    print(f"Rows dropped by the watermark (late data), this run: {dropped}")


def main():
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument("--kafka", default="kafka:9092")
    a.add_argument("--topic", default="train-stops")
    a.add_argument("--window", default="30 minutes", help="event-time window, e.g. '15 minutes'")
    a.add_argument("--trigger", default="10 seconds")
    a.add_argument("--watermark", default=WATERMARK, help="how late an event may be, e.g. '30 minutes'")
    a.add_argument("--run-seconds", type=int, default=0, help="stop after N seconds (0 = until Ctrl+C)")
    a.add_argument("--reset", action="store_true", help="delete output and checkpoints first (fresh run)")
    a.add_argument("--input-dir", help="test without Kafka: folder of text files with one JSON per line")
    a.add_argument("--driver-memory", default="2g")
    args = a.parse_args()

    if args.reset and OUT.exists():
        shutil.rmtree(OUT)
        print(f"Deleted {OUT}")
    OUT.mkdir(parents=True, exist_ok=True)

    spark = get_spark(args)
    df = parse_and_tag(spark, args)
    q_quality, q_main = start_quality(df, args), start_main(spark, df, args)
    print(f"Running (window {args.window}, watermark {args.watermark}, trigger {args.trigger}). Ctrl+C to stop.")

    dropped, seen, t0 = 0, set(), time.time()
    try:
        while q_main.isActive and q_quality.isActive:
            if args.run_seconds and time.time() - t0 > args.run_seconds:
                break
            time.sleep(5)
            for q in (q_main,):
                for p in q.recentProgress:
                    if p["batchId"] in seen or not p["numInputRows"]:
                        continue
                    seen.add(p["batchId"])
                    d = sum(s.get("numRowsDroppedByWatermark", 0) for s in p.get("stateOperators", []))
                    dropped += d
                    print(f"  batch {p['batchId']:>3}: {p['numInputRows']:>6} rows in, "
                          f"{d} dropped by watermark, watermark={p.get('eventTime', {}).get('watermark')}")
    except KeyboardInterrupt:
        print("Stopped by the user.")
    finally:
        for q in (q_main, q_quality):
            if q.isActive:
                q.stop()
        summary(spark, dropped)
        spark.stop()


if __name__ == "__main__":
    main()