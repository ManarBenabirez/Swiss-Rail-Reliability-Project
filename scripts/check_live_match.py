"""
Part 2 - why does the live producer send few arrivals?

Takes the latest saved live answer (data/stream_sample/explore/, from explore_gtfs_rt.py)
and follows the train stops step by step, like the producer does:
  live trip in the train timetable -> same service date -> same stop sequence
  -> event time = planned + delay -> arrived in the last 30 / 60 s?

  docker compose run --rm pipeline python scripts/check_live_match.py
"""
import json
import sys
from datetime import date, timedelta
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
from producer import load_timetable, stop_updates

files = sorted((ROOT / "data" / "stream_sample" / "explore").glob("gtfs_rt_*.json"))
if not files:
    sys.exit("No saved live answer: run scripts/explore_gtfs_rt.py first.")
feed = json.loads(files[-1].read_text(encoding="utf-8"))
t = int(feed["header"]["timestamp"])
print(f"Live answer: {files[-1].name}, feed time {pd.Timestamp(t, unit='s', tz='Europe/Zurich')}")

d = pd.Timestamp(t, unit="s", tz="Europe/Zurich").date()
tt = load_timetable([d - timedelta(1), d])
print(f"Timetable: {len(tt):,} train stops, {tt.trip_id.nunique():,} trips, days {sorted(tt.service_date.unique())}")

ups, cancelled = stop_updates(feed, set(tt.trip_id))
print(f"\n1. train stop updates in the live answer (trip in the timetable): {len(ups):,} "
    f"({ups.trip_id.nunique():,} trips, {cancelled} cancelled)")
print("   service dates in the live answer:", ups.service_date.value_counts().to_dict())

k2 = ups.merge(tt[["service_date", "trip_id"]].drop_duplicates(), on=["service_date", "trip_id"])
print(f"2. ... same trip AND same service date in the timetable: {len(k2):,} ({k2.trip_id.nunique():,} trips)")

m = ups.merge(tt, on=["service_date", "trip_id", "stop_sequence"])
print(f"3. ... and same stop sequence: {len(m):,}")
if len(k2) and len(m) < len(k2):
    ex = k2[~k2.set_index(["service_date", "trip_id", "stop_sequence"]).index.isin(
        m.set_index(["service_date", "trip_id", "stop_sequence"]).index)].head(1)
    if len(ex):
        r = ex.iloc[0]
        print(f"   example not matched: trip {r.trip_id}, live stop_sequence {r.stop_sequence}; "
            f"timetable sequences: {sorted(int(x) for x in tt[tt.trip_id == r.trip_id].stop_sequence.unique())[:30]}")

m["gap_min"] = (m["planned_epoch"] + m["delay_sec"] - t) / 60
print("\n4. event time - feed time, in minutes (negative = already arrived):")
print("  ", m.gap_min.describe(percentiles=[.05, .25, .5, .75, .95]).round(1).to_dict())
for lo, hi in [(-0.5, 0), (-1, 0), (-5, 0), (-30, 0), (-1e9, -30)]:
    print(f"   arrived between {lo:>6} and {hi} min: {((m.gap_min > lo) & (m.gap_min <= hi)).sum():,}")
print(f"   still to come: {(m.gap_min > 0).sum():,}")
print("\n   live stop updates per trip (median):", int(ups.groupby('trip_id').size().median()),
    "| stops per trip in the timetable (median):", int(tt.groupby(['service_date', 'trip_id']).size().median()))
