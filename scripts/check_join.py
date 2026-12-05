from pathlib import Path

import pandas as pd

r = pd.read_parquet("output/stream/results")
small = Path("part1_tables/baseline_station_hour.parquet")
b = pd.read_parquet(small if small.exists() else "data/parquet/baseline_station_hour")

ws = pd.to_datetime(r["window_start"])
if ws.dt.tz is None:
    ws = ws.dt.tz_localize("UTC")
loc = ws.dt.tz_convert("Europe/Zurich")
r["weekday"] = (loc.dt.day_of_week + 1) % 7 + 1         
r["hour"] = loc.dt.hour
r["window_local"] = loc.dt.strftime("%H:%M")
m = r.merge(b[["station_id", "weekday", "hour", "measured"]], on=["station_id", "weekday", "hour"], how="left")

print(f"windows: {len(r):,} | events in them: {int(r.n_events.sum()):,} | with a baseline: {r.usual_mean_min.notna().sum():,} "
      f"| abnormal: {int((r.abnormal == True).sum()):,} | written more than once: {int(r.duplicated(['station_id', 'window_start']).sum())}")
print(f"events per window: median {m.n_events.median():.0f}, windows with 1 event: {(m.n_events == 1).mean():.0%}")
print(f"cell absent from the baseline: {m.measured.isna().mean():.1%}")
for k in (1, 3, 5, 10):
    print(f"  baseline cell with at least {k:>2} observations: {(m.measured >= k).mean():.1%} of windows")
print("observations per cell (quantiles):", m.measured.quantile([.1, .25, .5, .75, .9]).round(0).to_dict())
a = r[r.abnormal == True].sort_values("z", ascending=False)
print(a[["window_local", "station_name", "n_events", "mean_delay_min", "usual_mean_min", "excess_min", "z"]].head(10).to_string())