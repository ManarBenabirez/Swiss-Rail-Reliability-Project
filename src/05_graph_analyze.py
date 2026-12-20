"""
Part 3 - Step 5: analyse the station graph with GraphFrames

Sub-question: which stations hold the Swiss train network together, and do delays spread
along its connections? Are the Part 1 weak points and the Part 2 abnormal stations at the
centre of the network or at its edges?


Input:  part3_graph/*.parquet (built by 04_graph_build.py from the Part 1 tables)
        part2_tables/abnormal_windows.csv, or output/stream/results after a Part 2 replay
Output: output/graph/*.csv, output/figures/fig6-8_*.png

  docker compose run --rm pipeline python src/05_graph_analyze.py
"""
import argparse
import json

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.collections import LineCollection
from matplotlib.ticker import FuncFormatter, LogLocator, NullFormatter
import numpy as np
import pandas as pd
from graphframes import GraphFrame
from graphframes.lib import AggregateMessages as AM
from pyspark import StorageLevel
from pyspark.sql import functions as F

from graph_common import (FIGURES, GRAPH_DIR, OUT_DIR, PART2_RESULTS, PART2_TABLE,
                          get_graph_spark)

PR_ITER = 30                 
LPA_ITER = 10                
NULL_SHUFFLES = 999          
CUT_CHECK = 10              
DETOUR = 1.2                 
THRESHOLDS = [0.0, 1.0, 5.0]  
TOP = 10

BLUE, ORANGE, RED, GREY = "#2a78d6", "#eb6834", "#c42a21", "#b9b8b3"
INK, INK2, GRID = "#0b0b0b", "#52514e", "#e4e3df"
COMMUNITY_COLORS = ["#2a78d6", "#eb6834", "#1f9e75", "#8a5cd1", "#d4a20c", "#c2477f", "#3aa6b9", "#7a8a2e"]


def show(pdf, name, n=TOP, title=None):
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    pdf.to_csv(OUT_DIR / f"{name}.csv", index=False)
    print(f"\n--- {title or name} ---")
    print(pdf.head(n).to_string(index=False))


def load_graph(spark, threshold=None):
    """The final graph, or (for the sensitivity analysis) the graph with another edge threshold."""
    if threshold is None:
        v = spark.read.parquet(str(GRAPH_DIR / "vertices.parquet"))
        e = spark.read.parquet(str(GRAPH_DIR / "edges.parquet"))
    else:
        v = spark.read.parquet(str(GRAPH_DIR / "vertices_all.parquet"))
        e = spark.read.parquet(str(GRAPH_DIR / "edges_all.parquet")).filter(F.col("trains_per_day") >= threshold)
        used = e.select(F.col("src").alias("id")).union(e.select(F.col("dst").alias("id"))).distinct()
        v = v.join(used, "id", "left_semi")
    return GraphFrame(v.cache(), e.cache())


def undirected(g):
    """Each pair of linked stations once, in both directions (for neighbours and spreading)."""
    e = g.edges.select("src", "dst", "trains_per_day")
    both = e.union(e.select(F.col("dst").alias("src"), F.col("src").alias("dst"), "trains_per_day"))
    return both.groupBy("src", "dst").agg(F.sum("trains_per_day").alias("trains_per_day"))



def degrees(g):
    nb = undirected(g).groupBy(F.col("src").alias("id")).agg(F.count("*").alias("neighbours"))
    d = (g.vertices.select("id", "name", "canton", "trains_per_day")
           .join(g.inDegrees, "id", "left").join(g.outDegrees, "id", "left").join(nb, "id", "left")
           .fillna(0, ["inDegree", "outDegree", "neighbours"]))
    return d


def triangles(g):
    t = g.triangleCount(StorageLevel.MEMORY_AND_DISK)
    return t.select("id", F.col("count").alias("triangles"))


def motifs(g):
    ne = g.edges.count()
    recip = g.find("(a)-[e1]->(b); (b)-[e2]->(a)").count()      
    one_way = (g.find("(a)-[e]->(b); !(b)-[]->(a)")
                .select(F.col("a.name").alias("from"), F.col("b.name").alias("to"),
                        F.round("e.trains_per_day", 1).alias("trains_per_day"), F.col("e.lines").alias("lines"))
                .orderBy(F.desc("trains_per_day")))
    
    triangles_abc = (g.find("(a)-[e1]->(b); (b)-[e2]->(c); (a)-[e3]->(c)")
                      .filter((F.col("a.id") != F.col("c.id")) & (F.col("a.id") != F.col("b.id"))
                              & (F.col("b.id") != F.col("c.id"))))
    express = triangles_abc.filter(
        (F.col("e1.distance_km") + F.col("e2.distance_km") <= DETOUR * F.col("e3.distance_km"))
        & (F.col("e3.travel_min") <= F.col("e1.travel_min") + F.col("e2.travel_min")))
    skipped = (express.groupBy(F.col("b.id").alias("id"), F.col("b.name").alias("skipped_station"))
                      .agg(F.count("*").alias("express_edges_around"),
                           F.round(F.sum("e3.trains_per_day"), 1).alias("express_trains_per_day"))
                      .orderBy(F.desc("express_trains_per_day")))
    n_one_way = one_way.count()
    summary = pd.DataFrame([
        ("edges", ne),
        ("reciprocal edges (a->b and b->a)", recip),
        ("reciprocal share %", round(100 * recip / ne, 1) if ne else None),
        ("one-way edges", n_one_way),
        ("motifs a->b->c with a->c (any route)", triangles_abc.count()),
        (f"express motifs: b on the way (detour <= {DETOUR:g}x), a->c not slower", express.count()),
        ("stations skipped by express trains", skipped.count()),
    ], columns=["motif", "count"])
    return summary, one_way.toPandas(), skipped.toPandas()


def components(g):
    cc = g.connectedComponents()                    
    sizes = cc.groupBy("component").agg(F.count("*").alias("stations"),
                                        F.concat_ws(", ", F.slice(F.sort_array(F.collect_list("name")), 1, 4))
                                        .alias("examples"))
    return cc.select("id", "component"), sizes.orderBy(F.desc("stations"))


def cut_stations_exact(g, main_ids):
    """EVERY station of the main component is tested: remove it and count the stations that lose
    their link to the main network (main size - 1 - largest piece left). Done in Python with a
    breadth-first search (1,500 stations: a fraction of a second each), because running one
    GraphFrames connectedComponents job per station would take hours. Stations with one
    neighbour cannot cut anything, so they are skipped."""
    main_ids = set(main_ids)
    adj = {i: set() for i in main_ids}
    for s, d in g.edges.select("src", "dst").toPandas().itertuples(index=False):
        if s in main_ids and d in main_ids:
            adj[s].add(d)
            adj[d].add(s)
    main_size = len(main_ids)
    rows = []
    for x in main_ids:
        if len(adj[x]) < 2:
            continue
        seen, largest = {x}, 0
        for start in adj[x]:
            if start in seen:
                continue
            seen.add(start)
            stack, size = [start], 0
            while stack:
                u = stack.pop()
                size += 1
                for w in adj[u]:
                    if w not in seen:
                        seen.add(w)
                        stack.append(w)
            largest = max(largest, size)
        rows.append((x, main_size - 1 - largest))
    return pd.DataFrame(rows, columns=["id", "stations_cut_off"])


def cut_stations(g, candidates, main_size):
    """GraphFrames version, used as a check of the exact Python result on the largest cuts:
    remove the station and recompute the connected components."""
    rows = []
    for vid, name in candidates:
        v = g.vertices.filter(F.col("id") != vid).select("id")
        e = g.edges.filter((F.col("src") != vid) & (F.col("dst") != vid)).select("src", "dst")
        cc = GraphFrame(v, e).connectedComponents(algorithm="graphx")
        largest = cc.groupBy("component").count().agg(F.max("count")).first()[0] or 0
        rows.append((vid, name, main_size - 1 - largest))
    return pd.DataFrame(rows, columns=["id", "station", "stations_cut_off"])


def weighted_pagerank(g, reset):
    """PageRank weighted by the number of trains. GraphFrames' pageRank ignores edge attributes,
    but it counts parallel edges (a station's out-degree is its number of out-edges, and each edge
    carries rank / out-degree). So we give it ONE edge per train: an edge A -> B used by 300 trains
    becomes 300 parallel edges, and a walker leaves A by A -> B with probability trains(A->B) / trains(A->*)."""
    multi = (g.edges.select("src", "dst", F.explode(F.sequence(F.lit(1), F.col("n_trains").cast("int"))))
              .select("src", "dst"))
    pr = GraphFrame(g.vertices.select("id"), multi).pageRank(resetProbability=reset, maxIter=PR_ITER).vertices
    total = pr.agg(F.sum("pagerank")).first()[0]
    return pr.select("id", (F.col("pagerank") / total).alias("pagerank_w"))


def builtin_pagerank(g, reset):
    """Unweighted: one edge per pair of stations, whatever the number of trains."""
    pr = g.pageRank(resetProbability=reset, maxIter=PR_ITER).vertices
    total = pr.agg(F.sum("pagerank")).first()[0]
    return pr.select("id", (F.col("pagerank") / total).alias("pagerank_u"))



def communities(g):
    lp = g.labelPropagation(maxIter=LPA_ITER).select("id", F.col("label").alias("community"))
    return lp


def canton_purity(v):
    """Share of the stations of each community that are in its most common canton."""
    c = v.dropna(subset=["canton"]).groupby(["community", "canton"]).size().rename("n").reset_index()
    tot = c.groupby("community")["n"].sum()
    top = c.sort_values("n", ascending=False).drop_duplicates("community").set_index("community")
    top["stations"] = tot
    top["purity_pct"] = (100 * top["n"] / top["stations"]).round(1)
    top = top.rename(columns={"canton": "main_canton"}).reset_index()
    names = v.sort_values("pagerank_w", ascending=False).drop_duplicates("community")[["community", "name"]]
    top = top.merge(names.rename(columns={"name": "most_central_station"}), on="community")
    return top[["community", "stations", "main_canton", "purity_pct", "most_central_station"]] \
        .sort_values("stations", ascending=False)



def upstream_delay(spark, g, delay_col="avg_delay_min"):
    """Mean delay of the stations just before each station, weighted by trains per day."""
    v = g.vertices.select("id", F.col(delay_col).alias("d"))
    e = g.edges.select("src", "dst", F.col("trains_per_day").alias("w"))
    gg = GraphFrame(v, e)
    
    agg = gg.aggregateMessages(
        [F.struct(F.sum(AM.msg.getField("wd")).alias("wd"), F.sum(AM.msg.getField("w")).alias("w")).alias("s")],
        sendToDst=[F.when(AM.src["d"].isNotNull(),
                          F.struct((AM.src["d"] * AM.edge["w"]).alias("wd"), AM.edge["w"].alias("w")))])
    return agg.select("id", (F.col("s.wd") / F.col("s.w")).alias("upstream_delay"))


def neighbour_delay(edges, delays, side):
    """Mean delay of the neighbours of each station, weighted by trains per day.
    side="up": stations just BEFORE (in-edges); side="down": stations just AFTER (out-edges)."""
    key, other = ("dst", "src") if side == "up" else ("src", "dst")
    m = edges.assign(d=edges[other].map(delays)).dropna(subset=["d"])
    wd = (m["d"] * m["trains_per_day"]).groupby(m[key]).sum()
    w = m["trains_per_day"].groupby(m[key]).sum()
    return wd / w


def spreading(spark, g, vpd):
    """Spearman correlation between a station's delay and the delay of the stations just before it.
    Two null models (999 shuffles each):
      A  delays shuffled between ALL stations: is there any link between neighbours' delays?
      B  delays shuffled only WITHIN each canton: the regional level of delay is kept (Valais is
         late everywhere), so a correlation above B is a link along the edges, not a regional effect.
    The same correlation with the stations just AFTER shows whether the link has a direction."""
    up = upstream_delay(spark, g).toPandas()                     
    own = vpd[vpd["part1_ranked"] == True][["id", "avg_delay_min"]].dropna()
    d = own.merge(up, on="id").dropna()
    real_up = d["avg_delay_min"].corr(d["upstream_delay"], method="spearman")

    edges = g.edges.select("src", "dst", "trains_per_day").toPandas()
    base = vpd[["id", "avg_delay_min", "canton"]].dropna(subset=["avg_delay_min"]).reset_index(drop=True)
    delays = base.set_index("id")["avg_delay_min"]

    check = neighbour_delay(edges, delays, "up")
    assert (check.reindex(d["id"]).values - d["upstream_delay"].values).__abs__().max() < 1e-9

    dn = neighbour_delay(edges, delays, "down").rename("down")
    dd = own.merge(dn, left_on="id", right_index=True)
    real_down = dd["avg_delay_min"].corr(dd["down"], method="spearman")

    ranked_ids = own["id"].values
    groups = [np.flatnonzero(base["canton"].fillna("?").values == c) for c in base["canton"].fillna("?").unique()]
    rng = np.random.default_rng(42)

    def corr_with(vals):
        s = pd.Series(vals, index=base["id"].values)
        u = neighbour_delay(edges, s, "up")
        x = pd.DataFrame({"own": s.reindex(ranked_ids).values, "up": u.reindex(ranked_ids).values}).dropna()
        return x["own"].corr(x["up"], method="spearman")

    null_all, null_canton = [], []
    vals0 = base["avg_delay_min"].values
    for _ in range(NULL_SHUFFLES):
        null_all.append(corr_with(rng.permutation(vals0)))
        v2 = vals0.copy()
        for idx in groups:
            v2[idx] = rng.permutation(v2[idx])
        null_canton.append(corr_with(v2))
    rows = [("stations (ranked in Part 1)", len(d)),
            ("Spearman: own delay vs stations just before", round(real_up, 3)),
            ("Spearman: own delay vs stations just after", round(real_down, 3))]
    for name, null in (("A shuffled between all stations", pd.Series(null_all)),
                       ("B shuffled within each canton", pd.Series(null_canton))):
        n_ge = int((null >= real_up).sum())
        rows += [(f"null {name}: mean Spearman", round(null.mean(), 3)),
                 (f"null {name}: 99th percentile", round(null.quantile(0.99), 3)),
                 (f"null {name}: shuffles >= real", f"{n_ge} of {len(null)}"),
                 (f"null {name}: p-value", round((1 + n_ge) / (1 + len(null)), 4))]
    return pd.DataFrame(rows, columns=["measure", "value"])


def edge_propagation(g):
    """Edge by edge, for the same trains: is a train late at B more often when it left A late
    than when it left A on time? (P(late | on time) is the fair baseline: same edges, same trains.)"""
    cols = g.edges.columns
    has_base = "n_src_on_time" in cols
    sums = [F.sum("n_late_after_late").alias("late_after_late"), F.sum("n_src_late").alias("src_late")]
    if has_base:
        sums += [F.sum("n_late_after_on_time").alias("late_after_on_time"),
                 F.sum("n_src_on_time").alias("src_on_time")]
    r = g.edges.filter("n_src_late >= 10").agg(*sums).first()
    p_after = r["late_after_late"] / r["src_late"] if r["src_late"] else None
    p_base = (r["late_after_on_time"] / r["src_on_time"]) if has_base and r["src_on_time"] else None
    if not has_base:
        print("  (edges built by an older 04_graph_build.py: rebuild the graph for the on-time baseline)")

    late_rate = (g.vertices.filter("measured > 0")
                 .agg(F.sum(F.col("measured") * (100 - F.col("punctual_pct")) / 100) / F.sum("measured")).first()[0])
    extra = [F.round(100 * F.col("p_late_after_on_time"), 1).alias("late_after_on_time_pct")] if has_base else []
    worst = (g.edges.filter("n_delay_pairs >= 100")
             .join(g.vertices.select(F.col("id").alias("src"), F.col("name").alias("from")), "src")
             .join(g.vertices.select(F.col("id").alias("dst"), F.col("name").alias("to")), "dst")
             .select("from", "to", "lines", F.round("trains_per_day", 1).alias("trains_per_day"),
                     F.round("delay_added_mean", 2).alias("delay_added_min"),
                     F.round(100 * F.col("p_late_after_late"), 1).alias("late_after_late_pct"), *extra)
             .orderBy(F.desc("delay_added_min")).toPandas())
    pct = lambda x: round(100 * x, 1) if x is not None else None
    summary = pd.DataFrame([
        ("edges with >= 10 late departures", g.edges.filter("n_src_late >= 10").count()),
        ("P(late at B | train left A late), %", pct(p_after)),
        ("P(late at B | train left A on time), same edges, %", pct(p_base)),
        ("P(late at a station), all measured arrivals, %", pct(late_rate)),
    ], columns=["measure", "value"])
    return summary, worst



def part2_abnormal(spark):
    if PART2_RESULTS.exists():
        r = spark.read.parquet(str(PART2_RESULTS)).filter("abnormal").toPandas()
        src = "output/stream/results"
    else:
        r = pd.read_csv(PART2_TABLE)
        src = str(PART2_TABLE.relative_to(PART2_TABLE.parents[1]))
    a = r.groupby("station_id").agg(abnormal_windows=("window_start", "count")).reset_index()
    print(f"  Part 2 abnormal windows from {src}: {len(r)} windows at {len(a)} stations")
    return a.rename(columns={"station_id": "id"})


def abnormal_groups(spark, g, ab_ids):
    """Are the abnormal stations next to each other? Connected groups of the abnormal subgraph."""
    ids = spark.createDataFrame([(int(i),) for i in ab_ids], "id long")
    sub = GraphFrame(g.vertices.join(ids, "id", "left_semi"),
                     g.edges.join(ids.withColumnRenamed("id", "src"), "src", "left_semi")
                            .join(ids.withColumnRenamed("id", "dst"), "dst", "left_semi"))
    links = sub.edges.count()
    grp = sub.connectedComponents(algorithm="graphx")
    groups = (grp.groupBy("component").agg(F.count("*").alias("stations"),
                                           F.concat_ws(", ", F.sort_array(F.collect_list("name"))).alias("names"))
                 .orderBy(F.desc("stations")).toPandas())
    return links, groups


def sensitivity(spark, reset, base_pr):
    rows = []
    base_top = set(base_pr.nlargest(TOP, "pagerank_w")["id"])
    for t in THRESHOLDS:
        g = load_graph(spark, t)
        nv, ne = g.vertices.count(), g.edges.count()
        _, sizes = components(g)
        sizes = sizes.toPandas()
        pr = weighted_pagerank(g, reset).toPandas()
        top = set(pr.nlargest(TOP, "pagerank_w")["id"])
        m = pr.merge(base_pr[["id", "pagerank_w"]], on="id", suffixes=("", "_base"))
        rows.append((t, nv, ne, len(sizes), int(sizes["stations"].iloc[0]),
                     len(top & base_top), round(m["pagerank_w"].corr(m["pagerank_w_base"], method="spearman"), 3)))
    return pd.DataFrame(rows, columns=["min_trains_per_day", "vertices", "edges", "components",
                                       "largest_component", f"top{TOP}_same_as_final", "spearman_pagerank_vs_final"])



def style(ax, title):
    ax.set_title(title, loc="left", fontsize=12, color=INK, fontweight="bold", pad=10)
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    for s in ("left", "bottom"):
        ax.spines[s].set_color(GRID)
    ax.tick_params(colors=INK2)


def savefig(fig, name):
    FIGURES.mkdir(parents=True, exist_ok=True)
    fig.tight_layout()
    fig.savefig(FIGURES / f"{name}.png", dpi=200, facecolor="white")
    plt.close(fig)
    print(f"  chart: {FIGURES / (name + '.png')}")


def label_points(ax, pts, near):
    """Name the points; labels of points close together are stacked (above, below, further below)."""
    done = []
    offsets = [(4, 4), (4, -10), (4, -21), (4, 15)]
    for name, x, y, kx, ky in pts:
        close = sum(abs(kx - a) < near[0] and abs(ky - b) < near[1] for a, b in done)
        ax.annotate(name, (x, y), xytext=offsets[min(close, len(offsets) - 1)], textcoords="offset points",
                    fontsize=7.5, color=INK)
        done.append((kx, ky))


def fig_map(v, e, comm):
    xy = v.set_index("id")[["lon", "lat"]]
    fig, ax = plt.subplots(figsize=(10, 6.6))
    seg = e.merge(xy, left_on="src", right_index=True).merge(xy, left_on="dst", right_index=True,
                                                             suffixes=("_a", "_b")).dropna()
    lines = [[(r.lon_a, r.lat_a), (r.lon_b, r.lat_b)] for r in seg.itertuples()]
    widths = (0.3 + 0.02 * seg["trains_per_day"].clip(upper=100)).tolist()
    ax.add_collection(LineCollection(lines, colors=GREY, linewidths=widths, alpha=0.6, zorder=1))
    big = comm.head(len(COMMUNITY_COLORS))["community"].tolist()
    colors = {c: COMMUNITY_COLORS[i] for i, c in enumerate(big)}
    p = v.dropna(subset=["lon", "lat"]).copy()
    p["color"] = p["community"].map(colors).fillna("#8f8e89")
    size = 3 + 260 * (p["pagerank_w"] / p["pagerank_w"].max()) ** 0.5
    ax.scatter(p["lon"], p["lat"], s=size, c=p["color"], edgecolors="white", linewidths=0.4, zorder=2)
    ab = p[p["abnormal_windows"] > 0]
    ax.scatter(ab["lon"], ab["lat"], s=40, facecolors="none", edgecolors=RED, linewidths=1.3, zorder=3,
               label="abnormal in Part 2")
    top = p.nlargest(8, "pagerank_w")
    label_points(ax, [(r.name, r.lon, r.lat, r.lon, r.lat) for r in top.itertuples()], near=(0.35, 0.12))
    ax.set_aspect(1 / 0.68)         
    ax.set_xticks([]), ax.set_yticks([])
    for s in ax.spines.values():
        s.set_visible(False)
    ax.legend(loc="lower left", frameon=False, fontsize=8)
    ax.set_title("Station graph: size = weighted PageRank, colour = community (8 largest)",
                 loc="left", fontsize=12, color=INK, fontweight="bold")
    savefig(fig, "fig6_graph_map")


def fig_degrees(d):
    dist = d["neighbours"].value_counts().sort_index()
    fig, ax = plt.subplots(figsize=(7, 4))
    ax.bar(dist.index, dist.values, color=BLUE, width=0.7)
    ax.set_yscale("log")
    ax.set_xlabel("neighbour stations (degree, both directions)", color=INK2)
    ax.set_ylabel("stations (log scale)", color=INK2)
    style(ax, "Degree distribution of the station graph")
    savefig(fig, "fig7_degree_distribution")


def fig_pagerank_delay(v):
    p = v[v["part1_ranked"] == True].dropna(subset=["avg_delay_min"])
    fig, ax = plt.subplots(figsize=(8, 5))
    ax.scatter(p["pagerank_w"] * 1000, p["avg_delay_min"], s=12, color=BLUE, alpha=0.6, edgecolors="none")
    weak = p[p["part1_delay_rank"] <= 5]
    ax.scatter(weak["pagerank_w"] * 1000, weak["avg_delay_min"], s=30, color=ORANGE, label="Part 1 weak points")
    label_points(ax, [(r.name, r.pagerank_w * 1000, r.avg_delay_min, np.log10(r.pagerank_w * 1000),
                       r.avg_delay_min) for r in weak.sort_values("pagerank_w").itertuples()], near=(0.14, 0.4))
    ax.set_xscale("log")
    ax.xaxis.set_major_locator(LogLocator(subs=(1, 2, 5)))
    ax.xaxis.set_major_formatter(FuncFormatter(lambda x, _: f"{x:g}"))
    ax.xaxis.set_minor_formatter(NullFormatter())
    ax.set_xlabel("weighted PageRank (x 1000, log scale)", color=INK2)
    ax.set_ylabel("average arrival delay (min, Part 1)", color=INK2)
    ax.legend(frameon=False, fontsize=8)
    style(ax, "Centrality vs average delay (stations ranked in Part 1)")
    savefig(fig, "fig8_pagerank_vs_delay")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--no-sensitivity", action="store_true", help="skip step 8 (faster)")
    args = ap.parse_args()

    spark = get_graph_spark("05_graph_analyze")
    g = load_graph(spark)
    meta = json.loads((GRAPH_DIR / "graph_meta.json").read_text())
    
    hops = meta["mean_stops_per_run"] - 1
    reset = round(1 / hops, 3)
    nv, ne = g.vertices.count(), g.edges.count()
    print(f"\nGraph: {nv:,} stations, {ne:,} directed edges, {meta['days']} days")
    print(f"PageRank reset probability = 1 / mean moves per train run "
          f"({meta['mean_stops_per_run']:.2f} stops = {hops:.2f} moves) = {reset}")

    
    d = degrees(g).toPandas()
    tri = triangles(g).toPandas()
    d = d.merge(tri, on="id", how="left")
    size = pd.DataFrame([
        ("vertices", nv), ("edges (directed)", ne),
        ("density E / (V (V-1))", round(ne / (nv * (nv - 1)), 6)),
        ("mean neighbours", round(d["neighbours"].mean(), 2)),
        ("median neighbours", d["neighbours"].median()),
        ("max neighbours", int(d["neighbours"].max())),
        ("stations with 1 neighbour (end of a service)", int((d["neighbours"] == 1).sum())),
        ("stations with 2 neighbours", int((d["neighbours"] == 2).sum())),
        ("stations with >= 3 neighbours (junction or express stop)", int((d["neighbours"] >= 3).sum())),
        ("triangles", int(d["triangles"].sum() // 3)),
    ], columns=["measure", "value"])
    show(size, "01_size_degrees", 20, "1. Size and degrees")
    show(d.sort_values("neighbours", ascending=False), "02_top_degree", title="Stations with most neighbours")
    fig_degrees(d)

    
    msum, one_way, skipped = motifs(g)
    show(msum, "03_motifs", 10, "2. Motifs")
    show(one_way, "04_one_way_edges", title="One-way edges (no train back)")
    show(skipped, "05_express_skipped", title="Stations skipped by express trains (b on the way from a to c)")

   
    cc, sizes = components(g)
    sizes = sizes.toPandas()
    show(sizes, "06_components", title="3. Connected components")
    main_comp = sizes["component"].iloc[0]
    main_size = int(sizes["stations"].iloc[0])

  
    prw = weighted_pagerank(g, reset)
    pru = builtin_pagerank(g, reset)
    v = (g.vertices.join(prw, "id").join(pru, "id").join(cc, "id")
          .join(communities(g), "id").toPandas())
    v = v.merge(d[["id", "neighbours", "inDegree", "outDegree", "triangles"]], on="id", how="left")
    v["rank_w"] = v["pagerank_w"].rank(ascending=False, method="min").astype(int)
    v["rank_u"] = v["pagerank_u"].rank(ascending=False, method="min").astype(int)
    v["in_main_component"] = v["component"] == main_comp

    
    main_ids = v.loc[v["in_main_component"], "id"].tolist()
    cut = cut_stations_exact(g, main_ids)
    v = v.merge(cut, on="id", how="left")
    v.loc[v["in_main_component"] & v["stations_cut_off"].isna(), "stations_cut_off"] = 0   =
    n_cut = int((v["stations_cut_off"] > 0).sum())
    print(f"\n  {len(cut)} stations of the main component tested: {n_cut} cut at least one station off")
    big = v[v["stations_cut_off"] > 0].nlargest(CUT_CHECK, "stations_cut_off")
    gf = cut_stations(g, list(zip(big["id"], big["name"])), main_size)
    same = (gf.set_index("id")["stations_cut_off"].sort_index()
            == big.set_index("id")["stations_cut_off"].sort_index()).all()
    print(f"  GraphFrames check on the {len(big)} largest cuts: {'same result' if same else 'DIFFERENT'}")

    cols = ["rank_w", "name", "canton", "pagerank_w", "rank_u", "neighbours", "trains_per_day",
            "avg_delay_min", "total_delay_min_per_day", "stations_cut_off"]
    top = v.sort_values("rank_w")[cols].copy()
    top["pagerank_w"] = (1000 * top["pagerank_w"]).round(2)
    show(top, "07_pagerank", 15, "4. Most central stations (weighted PageRank x 1000)")
    show(v[v["stations_cut_off"] > 0].sort_values("stations_cut_off", ascending=False)
          [["name", "canton", "rank_w", "neighbours", "stations_cut_off"]],
         "08_cut_stations", 15, f"Stations whose removal cuts stations off the main network ({n_cut} in all)")

   
    comm = canton_purity(v)
    n10 = int((comm["stations"] >= 10).sum())
    show(comm, "09_communities", 12, f"5. Communities (label propagation): {v['community'].nunique()} found, "
                                     f"{n10} with >= 10 stations")

  
    sp = spreading(spark, g, v)
    show(sp, "10_delay_spreading", 10, "6. Is a station late when the stations before it are late?")
    esum, worst = edge_propagation(g)
    show(esum, "11_edge_propagation", 10, "Edge by edge: does a late train stay late?")
    show(worst, "12_edges_adding_delay", 12, "Edges where the most delay is added (>= 100 measured trains)")

    
    ab = part2_abnormal(spark)
    v = v.merge(ab, on="id", how="left").fillna({"abnormal_windows": 0})
    links, groups = abnormal_groups(spark, g, ab["id"].tolist())
    
    main = v["in_main_component"]
    v["pr_percentile"] = np.nan
    v.loc[main, "pr_percentile"] = (100 * v.loc[main, "pagerank_w"].rank(pct=True)).round(1)
    comp_size = v.groupby("component")["id"].transform("count")
    v["component_size"] = comp_size
    p1 = v[v["part1_delay_rank"] <= TOP].sort_values("part1_delay_rank")[
        ["part1_delay_rank", "name", "rank_w", "pr_percentile", "neighbours", "stations_cut_off",
         "avg_delay_min", "community"]]
    show(p1, "13_part1_weak_points_in_graph", TOP, "7a. Part 1 weak points in the graph")
    p2 = v[v["abnormal_windows"] > 0].sort_values("abnormal_windows", ascending=False)[
        ["name", "canton", "abnormal_windows", "rank_w", "pr_percentile", "neighbours",
         "component_size", "in_main_component", "community"]]
    show(p2, "14_part2_abnormal_in_graph", 30, "7b. Part 2 abnormal stations in the graph")
    show(groups, "15_part2_abnormal_groups", 15,
         f"Abnormal stations linked to each other: {links} edges, {len(groups)} groups")
    ranked = v[v["part1_ranked"] == True]
    corr = pd.DataFrame([
        ("weighted PageRank", "total delay per day", ranked["pagerank_w"].corr(ranked["total_delay_min_per_day"], method="spearman")),
        ("weighted PageRank", "average delay", ranked["pagerank_w"].corr(ranked["avg_delay_min"], method="spearman")),
        ("weighted PageRank", "punctuality", ranked["pagerank_w"].corr(ranked["punctual_pct"], method="spearman")),
        ("weighted PageRank", "trains per day", ranked["pagerank_w"].corr(ranked["trains_per_day"], method="spearman")),
        ("unweighted PageRank", "average delay", ranked["pagerank_u"].corr(ranked["avg_delay_min"], method="spearman")),
        ("weighted PageRank", "unweighted PageRank", v["pagerank_w"].corr(v["pagerank_u"], method="spearman")),
    ], columns=["x", "y", "spearman"]).round(3)
    show(corr, "16_centrality_vs_delay", 10, "Centrality vs Part 1 delay (stations ranked in Part 1)")
    p2_main = p2[p2["in_main_component"]]
    print(f"\n  median PageRank percentile (main component): abnormal stations {p2_main['pr_percentile'].median():.1f} "
          f"({len(p2_main)} of {len(p2)} are in the main component), "
          f"Part 1 top-10 weak points {p1['pr_percentile'].median():.1f}")

  
    if not args.no_sensitivity:
        sens = sensitivity(spark, reset, v[["id", "pagerank_w"]])
        top_u = set(v.nsmallest(TOP, "rank_u")["id"]) & set(v.nsmallest(TOP, "rank_w")["id"])
        show(sens, "17_sensitivity_threshold", 10, "8. Sensitivity: weak-edge threshold")
        print(f"  weighted vs unweighted PageRank: {len(top_u)} of the top {TOP} in common")

    v.drop(columns=["component"]).to_csv(OUT_DIR / "stations_graph_measures.csv", index=False)
    print("\nCharts:")
    fig_map(v, g.edges.select("src", "dst", "trains_per_day").toPandas(), comm)
    fig_pagerank_delay(v)
    print(f"\nResults in {OUT_DIR}")
    spark.stop()


if __name__ == "__main__":
    main()
