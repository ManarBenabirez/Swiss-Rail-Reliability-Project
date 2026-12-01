"""
Part 2 - prepare the planned timetable of the trains, once, with Spark.

The live API gives, for each trip and stop, a delay but almost never a time.
The GTFS static timetable gives the planned time of every stop. This script keeps
only what the live producer needs:

  - train trips only (route_type 2 or 100-117),
  - only the trips that run on the chosen days (calendar + calendar_dates),
  - for each (trip, stop): planned arrival/departure (seconds after midnight of the
    service day; can be over 24 h for trips after midnight) and the station ID in
    the Part 1 format (ch:1:sloid:7000 -> 8507000).

Input:  data/gtfs/gtfs_static.zip (downloaded by scripts/explore_gtfs_static.py)
Output: data/gtfs/rail_stop_times/ (Parquet, one folder per service day)

  docker compose run --rm pipeline python src/prepare_timetable.py                 # yesterday, today, tomorrow
  docker compose run --rm pipeline python src/prepare_timetable.py --date 2026-12-02
"""
import argparse
import sys
import zipfile
from datetime import date, timedelta
from pathlib import Path

from pyspark.sql import functions as F

from spark_session import DATA_DIR, get_spark

GTFS_ZIP = DATA_DIR / "gtfs" / "gtfs_static.zip"
TXT_DIR = DATA_DIR / "gtfs" / "txt"
OUT = DATA_DIR / "gtfs" / "rail_stop_times"
FILES = ["routes.txt", "trips.txt", "calendar.txt", "calendar_dates.txt", "stop_times.txt"]
RAIL_TYPES = [2] + list(range(100, 118))
WEEKDAYS = ["monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday"]


def extract():
    """Unzip the files we need once (stop_times.txt is several GB)."""
    if not GTFS_ZIP.exists():
        sys.exit(f"{GTFS_ZIP} not found: run scripts/explore_gtfs_static.py first.")
    TXT_DIR.mkdir(parents=True, exist_ok=True)
    stamp = TXT_DIR / ".from_zip"
    zip_id = f"{GTFS_ZIP.stat().st_size}-{GTFS_ZIP.stat().st_mtime_ns}"
    if stamp.exists() and stamp.read_text() == zip_id and all((TXT_DIR / f).exists() for f in FILES):
        return
    with zipfile.ZipFile(GTFS_ZIP) as z:
        for f in FILES:
            print(f"  unzipping {f}")
            z.extract(f, TXT_DIR)
    stamp.write_text(zip_id)


def read(spark, name):
    return spark.read.option("header", True).csv(str(TXT_DIR / name))


def seconds(col):
    """'25:10:30' -> 90630 (GTFS times can be over 24:00 for trips after midnight)."""
    p = F.split(F.col(col), ":")
    return (p[0].cast("int") * 3600 + p[1].cast("int") * 60 + p[2].cast("int")).alias(col.replace("_time", "_sec"))


def active_services(spark, day):
    ymd = day.strftime("%Y%m%d")
    cal = (read(spark, "calendar.txt")
           .filter((F.col(WEEKDAYS[day.weekday()]) == "1")
                   & (F.col("start_date") <= ymd) & (F.col("end_date") >= ymd))
           .select("service_id"))
    exc = read(spark, "calendar_dates.txt").filter(F.col("date") == ymd)
    added = exc.filter(F.col("exception_type") == "1").select("service_id")
    removed = exc.filter(F.col("exception_type") == "2").select("service_id")
    return cal.union(added).distinct().join(removed, "service_id", "left_anti")


def main():
    a = argparse.ArgumentParser()
    a.add_argument("--date", action="append", type=date.fromisoformat,
                   help="service day YYYY-MM-DD (repeat for several); default: yesterday, today, tomorrow")
    args = a.parse_args()
    days = args.date or [date.today() + timedelta(d) for d in (-1, 0, 1)]

    extract()
    spark = get_spark("prepare_timetable")
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

    rail_routes = (read(spark, "routes.txt")
                   .filter(F.col("route_type").cast("int").isin(RAIL_TYPES))
                   .select("route_id", "agency_id", F.col("route_short_name").alias("line"),
                           F.col("route_type").cast("int").alias("route_type")))
    rail_trips = read(spark, "trips.txt").join(F.broadcast(rail_routes), "route_id") \
        .select("trip_id", "service_id", "route_id", "agency_id", "line", "route_type")

    per_day = []
    for day in days:
        trips_day = (rail_trips.join(active_services(spark, day), "service_id")
                     .withColumn("service_date", F.lit(day.isoformat()).cast("date"))
                     .drop("service_id"))
        per_day.append(trips_day)
    trips_all = per_day[0]
    for t in per_day[1:]:
        trips_all = trips_all.unionByName(t)
    trips_all = trips_all.cache()
    print(f"Train trips running on {', '.join(d.isoformat() for d in days)}: {trips_all.count():,}")

    sloid_num = F.regexp_extract("stop_id", r"^ch:1:sloid:(\d+)", 1)
    stops = (read(spark, "stop_times.txt")
             .select("trip_id", F.col("stop_sequence").cast("int").alias("stop_sequence"),
                     "stop_id", seconds("arrival_time"), seconds("departure_time"))
             .join(F.broadcast(trips_all), "trip_id")
             .withColumn("station_sloid", F.when(sloid_num != "", F.concat(F.lit("ch:1:sloid:"), sloid_num)))
             .withColumn("station_id",
                         F.when((sloid_num != "") & (sloid_num.cast("int") < 100000),
                                F.lit(8500000) + sloid_num.cast("int"))
                          .otherwise(F.regexp_extract("stop_id", r"^(85\d{5})", 1).try_cast("int"))))

    stops.write.mode("overwrite").partitionBy("service_date").parquet(str(OUT))

    result = spark.read.parquet(str(OUT)).filter(F.col("service_date").isin([d.isoformat() for d in days]))
    summary = (result.groupBy("service_date")
               .agg(F.countDistinct("trip_id").alias("trips"), F.count("*").alias("stops"),
                    F.round(100 * F.avg(F.col("station_id").isNotNull().cast("int")), 1).alias("pct_station_id"))
               .orderBy("service_date").collect())
    print("\nservice_date   trips    stops   % with a Part 1 station ID")
    for r in summary:
        print(f"{r['service_date']}  {r['trips']:>6,}  {r['stops']:>8,}   {r['pct_station_id']}%")
    print(f"\nWritten: {OUT}")
    spark.stop()


if __name__ == "__main__":
    main()
