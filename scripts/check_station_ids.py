import pandas as pd

tt = pd.read_parquet("data/gtfs/rail_stop_times", columns=["stop_id", "station_id"])
miss = tt[tt["station_id"].isna()]
print(f"Stops without station_id: {len(miss):,} of {len(tt):,}")
print("\nFirst 2 characters of stop_id (country code):")
print(miss["stop_id"].str[:2].value_counts().head(10))
print("\nExamples:", miss["stop_id"].drop_duplicates().head(15).tolist())