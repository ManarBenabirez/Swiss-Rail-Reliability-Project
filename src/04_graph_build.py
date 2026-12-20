"""
Part 3 - Step 4: build the station graph from the Part 1 tables.

Vertices = Swiss train stations. Edge A -> B = a train stops at A, then at B
(all trains from A to B = one edge, weight = trains per day).

Cleaning: self-loops, foreign stations, impossible travel times, weak edges
(< 1 train a day) and isolated stations are removed; quality rules R1-R3.

Output: part3_graph/ (the graph) and output/graph/ (cleaning reports).
"""

import csv
import json

import pandas as pd
from graphframes import GraphFrame
from pyspark import StorageLevel
from pyspark.sql import Window, functions as F
from collections import Counter
from graph_common import (GRAPH_DIR, OUT_DIR, PARQUET_DIR, get_graph_spark, haversine_km,
                          load_part1)

clean = load_part1("02_clean")
analyze = load_part1("03_analyze")

MIN_TRAINS_PER_DAY_EDGE = 1.0
SAME_PLACE_M = 50
MAX_SPEED_KMH = 250
LATE_MIN = clean.ON_TIME_LIMIT

report, rules = [], []


def step(name, before, after, reason, modified=0, unit="edges"):
    report.append((name, unit, before, after, before - after, modified, reason))
    print(f"  {name:<52} {before:>10,} -> {after:>10,} {unit:<9} modified {modified:>7,}")



def train_records(spark):
    """One row per train going from one stop to the next one, with travel time and delays."""
    st = spark.read.parquet(str(PARQUET_DIR / "stops_typed"))
    
    def on_day(c):
        d = F.to_date(c)
        return F.col(c).isNull() | ((d >= F.col("operating_day")) & (d <= F.date_add("operating_day", 1)))

    nine = F.col("station_id") > 9999999
    s = (st.filter(F.lower(F.trim("product")) == clean.TRAIN_PRODUCT)
           .filter(~F.coalesce(F.col("is_pass_through"), F.lit(False)))
           .filter(~F.coalesce(F.col("is_cancelled"), F.lit(False)))  
           .filter(on_day("planned_arrival") & on_day("planned_departure"))
           .withColumn("station_id", F.when(nine, (F.col("station_id") / 100).cast("int"))
                                       .otherwise(F.col("station_id")))
           .dropDuplicates(["operating_day", "trip_id", "station_id", "planned_arrival", "planned_departure"]))

    def delay(actual, planned, status):
        d = (F.unix_timestamp(actual) - F.unix_timestamp(planned)) / 60.0
        ok = (F.col(status) == "REAL") & F.col(planned).isNotNull() & F.col(actual).isNotNull() \
            & d.between(clean.MIN_DELAY, clean.MAX_DELAY)
        return F.when(ok, d)

    s = (s.withColumn("arr_delay", delay("actual_arrival", "planned_arrival", "arrival_status"))
          .withColumn("dep_delay", delay("actual_departure", "planned_departure", "departure_status"))
          .withColumn("t", F.coalesce("planned_arrival", "planned_departure")))

    w = Window.partitionBy("operating_day", "trip_id").orderBy("t", "planned_departure")
    nxt = lambda c: F.lead(c).over(w)
    rec = (s.select("operating_day", "trip_id", "line_text", "operator_abbr",
                    F.col("station_id").cast("long").alias("src"), F.col("planned_departure").alias("src_dep"),
                    F.col("dep_delay").alias("src_dep_delay"),
                    nxt("station_id").cast("long").alias("dst"), nxt("planned_arrival").alias("dst_arr"),
                    nxt("arr_delay").alias("dst_arr_delay"))
             .filter(F.col("dst").isNotNull())
             .withColumn("travel_min", (F.unix_timestamp("dst_arr") - F.unix_timestamp("src_dep")) / 60.0))
    return rec


def base_vertices(spark):
    """Swiss train stations of Part 1 (stops_clean) with name, canton and coordinates."""
    stops = spark.read.parquet(str(PARQUET_DIR / "stops_clean"))
    stations = spark.read.parquet(str(PARQUET_DIR / "stations_clean"))
    ids = (stops.groupBy("station_id")
                .agg(F.first("station_name", ignorenulls=True).alias("name_istdaten")))
    v = (ids.join(stations.select("station_id", "station_name", "canton", "lon", "lat"), "station_id", "left")
            .select(F.col("station_id").cast("long").alias("id"),
                    F.coalesce("station_name", "name_istdaten").alias("name"),
                    "canton", "lon", "lat"))
    return v, stops



def aggregate(rec, days):
    """All the trains from A to B -> one weighted edge A -> B."""
    both = F.col("src_dep_delay").isNotNull() & F.col("dst_arr_delay").isNotNull()
    src_late = both & (F.col("src_dep_delay") >= LATE_MIN)
    src_on_time = both & (F.col("src_dep_delay") < LATE_MIN)
    dst_late = F.col("dst_arr_delay") >= LATE_MIN
    return (rec.groupBy("src", "dst").agg(
        F.count("*").alias("n_trains"),
        (F.count("*") / days).alias("trains_per_day"),
        F.countDistinct("line_text").alias("n_lines"),
        F.concat_ws(" ", F.slice(F.array_sort(F.collect_set("line_text")), 1, 6)).alias("lines"),
        F.percentile_approx("travel_min", 0.5).alias("travel_min"),
        F.avg("dst_arr_delay").alias("dst_delay_mean"),
        F.avg(F.when(both, F.col("dst_arr_delay") - F.col("src_dep_delay"))).alias("delay_added_mean"),
        F.sum(both.cast("int")).alias("n_delay_pairs"),
        F.sum(src_late.cast("int")).alias("n_src_late"),
        F.sum((src_late & dst_late).cast("int")).alias("n_late_after_late"),
        F.sum(src_on_time.cast("int")).alias("n_src_on_time"),
        F.sum((src_on_time & dst_late).cast("int")).alias("n_late_after_on_time"),
    ))


def part1_metrics(spark, stops, days):
    """Part 1 numbers for every station (the Part 1 query, without the ranking threshold)."""
    stops.createOrReplaceTempView("stops")
    m = spark.sql(analyze.Q_STATIONS.format(days=days, min_trains=0, min_measured=0))
    ranked = (F.col("trains_per_day") >= analyze.MIN_TRAINS_PER_DAY) & \
             (F.col("measured") >= analyze.MIN_MEASURED_STATION)
    w = Window.orderBy(F.desc("total_delay_min_per_day"))
    m = m.withColumn("part1_ranked", ranked)
    rank = (m.filter("part1_ranked").withColumn("part1_delay_rank", F.row_number().over(w))
             .select("station_id", "part1_delay_rank"))
    return (m.join(rank, "station_id", "left")
             .select(F.col("station_id").cast("long").alias("id"), "trains_per_day", "lines", "measured",
                     "avg_delay_min", "punctual_pct", "total_delay_min_per_day",
                     "part1_ranked", "part1_delay_rank"))


def with_distance(e, v):
    """Distance between the two stations (km) and the speed it implies (km/h)."""
    a = v.select(F.col("id").alias("src"), F.col("lat").alias("lat1"), F.col("lon").alias("lon1"))
    b = v.select(F.col("id").alias("dst"), F.col("lat").alias("lat2"), F.col("lon").alias("lon2"))
    e = (e.drop("distance_km", "speed_kmh").join(a, "src", "left").join(b, "dst", "left")
          .withColumn("distance_km", haversine_km(F.col("lat1"), F.col("lon1"), F.col("lat2"), F.col("lon2")))
          .withColumn("speed_kmh", F.when(F.col("travel_min").isNotNull(),
                                          F.col("distance_km") / (F.greatest(F.col("travel_min"), F.lit(0.5)) / 60)))
          .drop("lat1", "lon1", "lat2", "lon2"))
    return e



def rule_r1_merge(v, e):
    """R1: two linked stations at the same place (< 50 m) are the same station -> merge them.
    Pattern (a)-[e]->(b), condition distance(a, b) < 50 m and a.id != b.id,
    consequence a.id = b.id. Repair: the station with fewer trains is merged into the other one."""
    g = GraphFrame(v, with_distance(e, v))
    hits = (g.find("(a)-[e]->(b)")
             .filter((F.col("e.distance_km") * 1000 < SAME_PLACE_M) & (F.col("a.id") != F.col("b.id")))
             .select(F.col("a.id").alias("a"), F.col("b.id").alias("b"),
                     F.col("a.name").alias("a_name"), F.col("b.name").alias("b_name"),
                     F.col("a.n_stops").alias("a_n"), F.col("b.n_stops").alias("b_n"),
                     (F.col("e.distance_km") * 1000).alias("m"))).collect()
    mapping = {}
    for h in hits:
        keep, drop = (h.a, h.b) if (h.a_n or 0) >= (h.b_n or 0) else (h.b, h.a)
        while keep in mapping:          
            keep = mapping[keep]
        if drop != keep:
            mapping[drop] = keep
    pairs = {tuple(sorted((h.a, h.b))) for h in hits}
    print(f"  R1 violations: {len(pairs)} pairs of linked stations < {SAME_PLACE_M} m apart")
    shown = set()
    for h in hits:
        if tuple(sorted((h.a, h.b))) not in shown and len(shown) < 10:
            shown.add(tuple(sorted((h.a, h.b))))
            print(f"     {h.a_name} ({h.a}) - {h.b_name} ({h.b}): {h.m:.0f} m")
    rules.append(("R1 same place = same station",
                  f"(a)-[e]->(b), distance(a,b) < {SAME_PLACE_M} m, a.id != b.id  =>  a.id = b.id",
                  len(pairs), len(mapping), "merge vertices: the one with fewer stops into the other"))
    return mapping


def rule_r2_canton(v, e):
    """R2: a station has the canton of its neighbours, if they all have the same canton.
    """
    g = GraphFrame(v, e)
    missing = F.col("a.canton").isNull() | (F.col("a.canton") == "UNKNOWN")
    known = F.col("b.canton").isNotNull() & (F.col("b.canton") != "UNKNOWN")
    out_n = g.find("(a)-[e]->(b)").filter(missing & known)
    in_n = g.find("(b)-[e]->(a)").filter(missing & known)
    nb = (out_n.select(F.col("a.id").alias("id"), F.col("b.canton").alias("c"))
               .union(in_n.select(F.col("a.id").alias("id"), F.col("b.canton").alias("c"))))
    n_missing = v.filter(F.col("canton").isNull() | (F.col("canton") == "UNKNOWN")).count()
    fix = (nb.groupBy("id").agg(F.countDistinct("c").alias("k"), F.first("c").alias("fix_canton"))
             .filter("k = 1").select("id", "fix_canton"))
    n_fixed = fix.count()
    print(f"  R2 violations: {n_missing} stations without canton, {n_fixed} repaired from their neighbours")
    rules.append(("R2 canton from neighbours",
                  "(a)-[e]-(b), a.canton missing, b.canton known  =>  a.canton = b.canton",
                  n_missing, n_fixed, "change property value when all neighbours have the same canton; "
                                      "else left missing (border between cantons)"))
    v = (v.join(fix, "id", "left")
          .withColumn("canton_repaired", F.col("fix_canton").isNotNull())
          .withColumn("canton", F.coalesce("fix_canton", "canton")).drop("fix_canton"))
    return v


def rule_r3_coordinates(v, e):
    """R3: the coordinates must allow the planned travel time."""
    e = with_distance(e, v)
    g = GraphFrame(v, e)
    bad = g.find("(a)-[e]->(b)").filter(F.col("e.speed_kmh") > MAX_SPEED_KMH)
    n_bad = bad.count()
    ends = (bad.select(F.col("a.id").alias("id")).union(bad.select(F.col("b.id").alias("id")))
               .groupBy("id").agg(F.count("*").alias("n_bad")))
    deg = (e.select(F.col("src").alias("id")).union(e.select(F.col("dst").alias("id")))
            .groupBy("id").agg(F.count("*").alias("n_all")))
    wrong = ends.join(deg, "id").filter("n_bad = n_all").select("id").withColumn("coords_wrong", F.lit(True))
    n_wrong = wrong.count()
    for r in (bad.select("a.name", "b.name", "e.distance_km", "e.travel_min", "e.speed_kmh")
                 .orderBy(F.desc("e.speed_kmh")).limit(5).collect()):
        
        def fmt(x, spec):
            return "n/a" if x is None else format(x, spec)

        print(f"     {r[0]} -> {r[1]}: {fmt(r[2], '.1f')} km in {fmt(r[3], '.1f')} min = {fmt(r[4], '.0f')} km/h")
        
    print(f"  R3 violations: {n_bad} edges faster than {MAX_SPEED_KMH} km/h, "
          f"{n_wrong} stations with wrong coordinates")
    rules.append(("R3 coordinates fit the travel time",
                  f"(a)-[e]->(b), distance(a,b) / e.travel_min > {MAX_SPEED_KMH} km/h  =>  violation",
                  n_bad, n_wrong, "change property value: coordinates set to NULL when ALL the edges "
                                  "of the station are impossible"))
    v = (v.join(wrong, "id", "left")
          .withColumn("coords_wrong", F.coalesce("coords_wrong", F.lit(False)))
          .withColumn("lon", F.when(F.col("coords_wrong"), None).otherwise(F.col("lon")))
          .withColumn("lat", F.when(F.col("coords_wrong"), None).otherwise(F.col("lat"))))
    return v, with_distance(e.drop("distance_km", "speed_kmh"), v)



def save(df, name):
    GRAPH_DIR.mkdir(exist_ok=True)
    pdf = df.toPandas()
    pdf.to_parquet(GRAPH_DIR / f"{name}.parquet", index=False)
    print(f"  {name:<14}{len(pdf):>8,} rows -> part3_graph/{name}.parquet")
    return pdf


def components(v, e):
    """Weakly connected components, computed in Python (the graph is tiny)."""
    ids = [r[0] for r in v.select("id").collect()]
    edges = [(r[0], r[1]) for r in e.select("src", "dst").collect()]
    parent = {i: i for i in ids}

    def find(x):
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    for s, d in edges:
        if s in parent and d in parent:
            ra, rb = find(s), find(d)
            if ra != rb:
                parent[ra] = rb

    counts = Counter(find(i) for i in ids)
    return (pd.DataFrame(list(counts.items()), columns=["component", "count"])
              .sort_values("count", ascending=False).reset_index(drop=True))

def main():
    spark = get_graph_spark("04_graph_build")
    v, stops = base_vertices(spark)
    days = stops.select("operating_day").distinct().count()
    print(f"\n=== Records: one row per train going from one stop to the next ({days} days) ===")

    rec = train_records(spark).persist(StorageLevel.MEMORY_AND_DISK)
    n0 = rec.count()
    step("0. train runs -> consecutive stop pairs", n0, n0, "one row per train from a stop to its next stop",
         unit="records")

    rec1 = rec.filter(F.col("src") != F.col("dst"))
    n1 = rec1.count()
    step("1. self-loops removed", n0, n1, "next stop = same station (a 9-digit platform ID that is the "
         "same station once normalised): no movement in the network", unit="records")

    ids = v.select("id")
    rec2 = (rec1.join(ids.withColumnRenamed("id", "src"), "src", "left_semi")
                .join(ids.withColumnRenamed("id", "dst"), "dst", "left_semi"))
    n2 = rec2.count()
    step("2. dangling edges removed", n1, n2, "source or destination is not a vertex: foreign station "
         "(international trains) or a station outside the Part 1 table", unit="records")

    rec3 = rec2.filter(F.col("travel_min").isNull() | (F.col("travel_min") >= 0))
    n3 = rec3.count()
    step("3. negative travel time removed", n2, n3, "arrival at B before departure from A: "
         "stops of the run in the wrong order", unit="records")

    n3_before = n3
    rec3 = rec3.filter(F.col("travel_min").isNotNull())
    n3 = rec3.count()
    step("3b. no travel time removed", n3_before, n3, "A has no planned departure (the run ends at A) or B "
         "has no planned arrival (a run starts at B): two runs share a trip ID, no train goes from A to B",
         unit="records")


    runs = rec3.groupBy("operating_day", "trip_id").agg((F.count("*") + 1).alias("stops"))
    mean_stops = runs.agg(F.avg("stops")).first()[0]

    n_stops = stops.groupBy(F.col("station_id").cast("long").alias("id")).agg(F.count("*").alias("n_stops"))
    v = v.join(n_stops, "id", "left").persist()

    e = aggregate(rec3, days).persist()
    ne = e.count()
    step("4. parallel records -> one edge per (A, B)", n3, ne, "all the trains from A to B in "
         f"{days} days aggregated; weight = trains per day", unit="edges")

    # data quality rules
    print("\n=== Data quality rules (motif queries + repair) ===")
    mapping = rule_r1_merge(v, e)
    if mapping:
        m = spark.createDataFrame(list(mapping.items()), "old long, new long")
        remap = lambda df, c: (df.join(m.withColumnRenamed("old", c), c, "left")
                                 .withColumn(c, F.coalesce("new", c)).drop("new"))
        rec3 = remap(remap(rec3, "src"), "dst").filter(F.col("src") != F.col("dst"))
        stops = (stops.join(m.withColumnRenamed("old", "station_id"), "station_id", "left")
                      .withColumn("station_id", F.coalesce("new", "station_id")).drop("new"))
        v = v.join(m.withColumnRenamed("old", "id"), "id", "left_anti")
        e = aggregate(rec3, days).persist()
    nv_before = v.count()
    step("5a. R1: vertices merged", nv_before + len(mapping), nv_before,
         "same place (< 50 m, linked by an edge) = same station", modified=len(mapping), unit="vertices")
    ne_r1 = e.count()
    step("5b. R1: edges rebuilt after the merge", ne, ne_r1,
         "the edge between two merged stations disappears; their edges are combined", unit="edges")

    metrics = part1_metrics(spark, stops, days)
    v = v.join(metrics, "id", "left")
    v = rule_r2_canton(v, e)
    v, e = rule_r3_coordinates(v, e)
    e = (e.withColumn("p_late_after_late", F.when(F.col("n_src_late") >= 10,
                                                  F.col("n_late_after_late") / F.col("n_src_late")))
          .withColumn("p_late_after_on_time", F.when(F.col("n_src_on_time") >= 10,
                                                     F.col("n_late_after_on_time") / F.col("n_src_on_time")))
          .withColumn("weight", F.col("trains_per_day")))
    v = v.persist()
    e = e.persist()

    print("\n=== Structural cleaning of the graph ===")
    ne_all, nv_all = e.count(), v.count()
    save(v, "vertices_all")
    save(e, "edges_all")

    e_final = e.filter(F.col("trains_per_day") >= MIN_TRAINS_PER_DAY_EDGE)
    ne_final = e_final.count()
    step("6. weak edges removed", ne_all, ne_final,
         f"fewer than {MIN_TRAINS_PER_DAY_EDGE:g} train a day on average: diversions, special and "
         "empty runs, not the regular network (sensitivity: see 05_graph_analyze.py)")

    used = e_final.select(F.col("src").alias("id")).union(e_final.select(F.col("dst").alias("id"))).distinct()
    v_final = v.join(used, "id", "left_semi")
    nv_final = v_final.count()
    step("7. isolated vertices removed", nv_all, nv_final,
         "no edge left: stations only on weak edges or only reached from abroad", unit="vertices")

    comp = components(v_final, e_final)
    small = comp[comp["count"] < 10]
    step(f"8. {len(small)} small components (< 10 stations) kept", nv_final, nv_final,
         f"{len(comp)} components; {len(small)} small ones = separate networks (e.g. a line with "
         "its own station IDs); kept and analysed", unit="vertices")

    print("\n=== Final graph ===")
    save(v_final, "vertices")
    save(e_final, "edges")

    # checks of the entities
    dup = v_final.groupBy("id").count().filter("count > 1").count()
    no_part1 = v_final.filter(F.col("trains_per_day").isNull()).count()
    print(f"  unique vertex IDs: {'yes' if dup == 0 else 'NO, ' + str(dup) + ' duplicated'}; "
          f"vertices without Part 1 numbers: {no_part1}")

    density = ne_final / (nv_final * (nv_final - 1)) if nv_final > 1 else 0
    size = pd.DataFrame([
        ("days", days), ("vertices", nv_final), ("edges (directed)", ne_final),
        ("density E / (V (V-1))", round(density, 6)),
        ("components", len(comp)), ("largest component (vertices)", int(comp["count"].iloc[0])),
        ("mean stops per train run (Swiss part)", round(mean_stops, 2)),
        ("train records behind the edges", int(e_final.agg(F.sum("n_trains")).first()[0] or 0)),
        ("vertices with unique IDs", dup == 0),
    ], columns=["measure", "value"])

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    (GRAPH_DIR / "graph_meta.json").write_text(json.dumps(
        {"days": days, "mean_stops_per_run": round(mean_stops, 2),
         "min_trains_per_day_edge": MIN_TRAINS_PER_DAY_EDGE}, indent=2))
    size.to_csv(OUT_DIR / "graph_size.csv", index=False)
    comp.to_csv(OUT_DIR / "components.csv", index=False)
    print(size.to_string(index=False))
    with open(OUT_DIR / "graph_build_report.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["step", "unit", "before", "after", "removed", "modified", "reason"])
        w.writerows(report)
    with open(OUT_DIR / "quality_rules.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["rule", "pattern => consequence", "violations", "repaired", "repair"])
        w.writerows(rules)
    print(f"\nReports written to {OUT_DIR}")
    spark.stop()


if __name__ == "__main__":
    main()
