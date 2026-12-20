"""
Part 3 - copy the abnormal windows of the last Part 2 run into the repository.

Part 3 only needs the abnormal
windows (32 rows for the replay of the recorded sample), so they are saved as a small CSV,
with the window times in Swiss local time. Run it after a replay of the recorded sample:

  docker compose run --rm pipeline python scripts/export_part2_results.py
"""
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "output" / "stream" / "results"
OUT = ROOT / "part2_tables" / "abnormal_windows.csv"
COLS = ["window_start", "window_end", "station_id", "station_name", "canton", "n_events",
        "mean_delay_min", "usual_mean_min", "usual_std_min", "excess_min", "z"]


def main():
    if not RESULTS.exists():
        raise SystemExit("No Part 2 results: run the streaming job and a replay first (README, Part 2).")
    r = pd.read_parquet(RESULTS)
    a = r[r["abnormal"].fillna(False).astype(bool)][COLS].copy()
    for c in ("window_start", "window_end"):          
        t = pd.to_datetime(a[c])
        t = t.dt.tz_localize("UTC") if t.dt.tz is None else t.dt.tz_convert("UTC")
        a[c] = t.dt.tz_convert("Europe/Zurich").dt.tz_localize(None)
    num = ["mean_delay_min", "usual_mean_min", "usual_std_min", "excess_min", "z"]
    a[num] = a[num].round(2)
    a = a.sort_values(["window_start", "station_id"])
    OUT.parent.mkdir(exist_ok=True)
    a.to_csv(OUT, index=False)
    print(f"{len(a)} abnormal windows at {a.station_id.nunique()} stations -> {OUT.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
