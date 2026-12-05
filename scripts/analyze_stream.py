"""
Part 2 - analysis of a replay: how the abnormal stations evolve over time, and which lines they are on.

Uses the results of the last streaming run (output/stream/results) and the recording that was replayed
(for the line of every train). Run it after a replay of the recorded sample:

  docker compose run --rm pipeline python scripts/analyze_stream.py

Prints
  1. per 30-min slot: windows judged, abnormal windows, abnormal stations
  2. per line: abnormal station windows where this line's trains were late, and the line over the whole sample
Saves the figure docs/figures/part2_abnormal.png (abnormal stations x slots, grouped by line).
"""
import argparse
import gzip
import json
import sys
import zipfile
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.colors import BoundaryNorm, ListedColormap   
from matplotlib.patches import Patch, Rectangle      
import pandas as pd                                 

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "output" / "stream" / "results"
SAMPLE = ROOT / "stream_sample" / "live_2026-12-02_1025.jsonl.gz"
GTFS_ZIP = ROOT / "data" / "gtfs" / "gtfs_static.zip"
LATE_LINE_MIN = 2.0          # a line "is late" at an abnormal station if its trains there average >= 2 min
TZ = "Europe/Zurich"

# sequential blue (one hue, light -> dark) for the excess delay of abnormal windows
BINS = [2, 3, 5, 8, 12, 30]
BLUES = ["#84b9f3", "#519ced", "#257de0", "#1b64be", "#0e3d7e"]
NORMAL, EMPTY, GRID, INK, INK2 = "#e4e4e4", "#ffffff", "#d0d0d0", "#1f1f1f", "#5c5c5c"


def utc(s):
    s = pd.to_datetime(s, utc=False)
    return s.dt.tz_localize("UTC") if s.dt.tz is None else s.dt.tz_convert("UTC")


def operator_names():
    """GTFS agency_id -> short operator name, if the timetable zip is there (optional)."""
    if not GTFS_ZIP.exists():
        return {}
    with zipfile.ZipFile(GTFS_ZIP) as z, z.open("agency.txt") as f:
        a = pd.read_csv(f, dtype=str)
    return dict(zip(a.agency_id, a.agency_name))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--file", type=Path, default=SAMPLE, help="the recording that was replayed")
    ap.add_argument("--figure", type=Path, default=ROOT / "docs" / "figures" / "part2_abnormal.png")
    args = ap.parse_args()

    if not RESULTS.exists():
        sys.exit("No results: run the streaming job and a replay first (README, Part 2).")
    r = pd.read_parquet(RESULTS)
    r["ws"], r["we"] = utc(r["window_start"]), utc(r["window_end"])
    size = (r.we - r.ws).iloc[0]

    with gzip.open(args.file, "rt", encoding="utf-8") as f:
        ev = pd.DataFrame([json.loads(line) for line in f if line.strip()])
    ev = ev[ev.station_id.notna()].copy()
    ev["station_id"] = ev.station_id.astype("int64")
    ev["ts"] = pd.to_datetime(ev.event_time, utc=True)
    ev["ws"] = ev.ts.dt.floor(size)
    ev["delay_min"] = ev.delay_sec / 60
    ev["operator"] = ev.operator.astype(str)

    if not r.ws.between(ev.ts.min().floor(size), ev.ts.max()).all():
        sys.exit(f"The results are not from a replay of {args.file.name}: replay it first, then run this script.")

    ops = operator_names()
    ev["line_name"] = ev.line.fillna("?") + " (" + ev.operator.map(lambda o: ops.get(o, f"operator {o}")) + ")"
    local = lambda t: t.dt.tz_convert(TZ).dt.strftime("%H:%M")    

    # ---- 1. evolution over time --------------------------------------------------------------
    r["slot"] = local(r.ws)
    judged = r[r.abnormal.notna() & (r.n_events >= 2)]
    ab = r[r.abnormal == True].copy()                               
    evo = (r.groupby("slot").agg(windows=("station_id", "size"))
           .join(judged.groupby("slot").agg(judged=("station_id", "size")))
           .join(ab.groupby("slot").agg(abnormal=("station_id", "size"),
                                        stations=("station_name", lambda s: ", ".join(sorted(s)))))
           .fillna({"judged": 0, "abnormal": 0, "stations": ""}))
    evo["% of judged"] = (100 * evo.abnormal / evo.judged).round(1)
    print(f"Results: {len(r):,} windows of {int(size.total_seconds() // 60)} min, {len(ab)} abnormal; "
          f"recording {args.file.name} ({len(ev):,} arrivals at Swiss stations)\n")
    print("1. Evolution over time (judged = at least 2 trains and a baseline)")
    with pd.option_context("display.max_colwidth", 200, "display.width", 250):
        print(evo[["windows", "judged", "abnormal", "% of judged", "stations"]].astype(
            {"judged": int, "abnormal": int}).to_string(), "\n")

    # ---- 2. abnormal stations by line --------------------------------------------------------
    per = (ev.merge(ab[["station_id", "ws", "station_name", "slot", "excess_min"]], on=["station_id", "ws"])
           .groupby(["station_name", "slot", "line_name"])
           .agg(trains=("trip_id", "size"), mean_delay=("delay_min", "mean")).reset_index())
    late = per[per.mean_delay >= LATE_LINE_MIN]
    whole = (ev.groupby("line_name").agg(trains=("trip_id", "size"), stations=("station_id", "nunique"),
                                         mean_delay=("delay_min", "mean"),
                                         late_3min=("delay_min", lambda d: 100 * (d >= 3).mean())))
    by_line = (late.groupby("line_name")
               .agg(abnormal_windows=("station_name", "size"), abnormal_stations=("station_name", "nunique"),
                    slots=("slot", lambda s: ", ".join(sorted(set(s)))),
                    which=("station_name", lambda s: ", ".join(sorted(set(s)))))
               .join(whole.add_prefix("whole_sample_"))
               .sort_values(["abnormal_stations", "abnormal_windows"], ascending=False))
    by_line["whole_sample_mean_delay"] = by_line.whole_sample_mean_delay.round(2)
    by_line["whole_sample_late_3min"] = by_line.whole_sample_late_3min.round(1)
    print(f"2. Lines whose trains were at least {LATE_LINE_MIN:g} min late on average at an abnormal station")
    with pd.option_context("display.max_colwidth", 120, "display.width", 300):
        print(by_line.to_string(), "\n")
    print("   whole sample, all lines: mean delay "
          f"{ev.delay_min.mean():.2f} min, {100 * (ev.delay_min >= 3).mean():.1f}% of trains 3+ min late")

    # ---- figure: abnormal stations x slots, grouped by their most delayed line ------------------
    dom = (per.sort_values("mean_delay", ascending=False).drop_duplicates(["station_name", "slot"])
           .groupby("station_name").line_name.agg(lambda s: s.value_counts().index[0]))
    order = (pd.DataFrame({"line": dom}).join(by_line.abnormal_stations, on="line")
             .reset_index().sort_values(["abnormal_stations", "line", "station_name"],
                                        ascending=[False, True, True]))
    slots = sorted(r.slot.unique())
    cells = r.set_index(["station_name", "slot"])
    cmap, norm = ListedColormap(BLUES), BoundaryNorm(BINS, len(BLUES))

    n = len(order)
    fig, ax = plt.subplots(figsize=(7.2, 0.24 * n + 1.3), dpi=200)
    for i, row in enumerate(order.itertuples()):
        y = n - 1 - i
        for j, s in enumerate(slots):
            c = cells.loc[(row.station_name, s)] if (row.station_name, s) in cells.index else None
            if isinstance(c, pd.DataFrame):
                c = c.iloc[0]
            if c is None or pd.isna(c.abnormal) or c.n_events < 2:
                fill, label = EMPTY, ""
            elif c.abnormal:
                fill, label = cmap(norm(c.excess_min)), f"+{c.excess_min:.1f}"
            else:
                fill, label = NORMAL, ""
            ax.add_patch(Rectangle((j + 0.03, y + 0.06), 0.94, 0.88, facecolor=fill,
                                   edgecolor=GRID if fill == EMPTY else fill, linewidth=0.5))
            if label:
                ax.text(j + 0.5, y + 0.5, label, ha="center", va="center", fontsize=6.5,
                        color="white" if c.excess_min >= 5 else INK)
        ax.text(-0.08, y + 0.5, row.station_name, ha="right", va="center", fontsize=7, color=INK)
    # line groups
    for line, g in order.groupby("line", sort=False):
        top = n - 1 - g.index.map(list(order.index).index).min()
        bottom = n - 1 - g.index.map(list(order.index).index).max()
        ax.text(len(slots) + 0.12, (top + bottom + 1) / 2, line.split(" (")[0], ha="left", va="center", fontsize=7.5, color=INK2)
        if bottom > 0:
            ax.plot([-2.6, len(slots) + 2.6], [bottom, bottom], color=GRID, linewidth=0.5, clip_on=False)
    ax.set_xlim(0, len(slots))
    ax.set_ylim(0, n)
    ax.set_xticks([j + 0.5 for j in range(len(slots))])
    ax.set_xticklabels([f"{s}–{(pd.Timestamp(s) + size):%H:%M}" for s in slots], fontsize=7, color=INK)
    ax.xaxis.tick_top()
    ax.tick_params(length=0)
    ax.set_yticks([])
    for side in ax.spines.values():
        side.set_visible(False)
    legend = [Patch(facecolor=BLUES[k], label=f"abnormal, +{BINS[k]}–{BINS[k + 1]} min" if k < len(BLUES) - 1
                    else f"abnormal, +{BINS[k]} min or more") for k in range(len(BLUES))]
    legend += [Patch(facecolor=NORMAL, label="judged, normal"),
               Patch(facecolor=EMPTY, edgecolor=GRID, label="not judged (under 2 trains or no baseline)")]
    ax.legend(handles=legend, loc="upper center", bbox_to_anchor=(0.5, -0.02), ncol=3, fontsize=6.3,
              frameon=False, handlelength=1.2, columnspacing=1.0)
    args.figure.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(args.figure, bbox_inches="tight")
    shown = args.figure.relative_to(ROOT) if args.figure.resolve().is_relative_to(ROOT) else args.figure
    print(f"\nFigure saved: {shown}")


if __name__ == "__main__":
    main()
