"""
Part 2 - copy the two Part 1 tables the streaming job needs into the repository.

The full Part 1 data (data/parquet) is not in Git. The streaming job only needs:
  baseline_station_hour   usual delay per station, weekday and hour
  stations_clean          station names and cantons
Both are small, so they are saved as single Parquet files in part1_tables/ and committed.
Anyone who clones the repository can then run Part 2 without running Part 1 first.

  docker compose run --rm pipeline python src/export_part1_tables.py
"""
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "data" / "parquet"
DST = ROOT / "part1_tables"

TABLES = {
    "baseline_station_hour": ["station_id", "weekday", "hour", "measured",
                              "mean_delay_min", "std_delay_min", "p90_delay_min"],
    "stations_clean": ["station_id", "station_name", "canton"],
}


def main():
    DST.mkdir(exist_ok=True)
    for name, cols in TABLES.items():
        if not (SRC / name).exists():
            raise SystemExit(f"{SRC / name} not found: run Part 1 first (run_pipeline.sh).")
        df = pd.read_parquet(SRC / name)
        df = df[[c for c in cols if c in df.columns]]
        if name == "stations_clean":
            df = df.drop_duplicates("station_id")
        out = DST / f"{name}.parquet"
        df.to_parquet(out, index=False)
        print(f"{name:<24}{len(df):>9,} rows  {out.stat().st_size / 1e6:6.2f} MB  -> {out.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
