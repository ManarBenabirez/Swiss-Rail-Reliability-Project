import glob, gzip, json
import pandas as pd

f = sorted(glob.glob("stream_sample/live_*.jsonl.gz"))[-1]
df = pd.DataFrame([json.loads(l) for l in gzip.open(f, "rt", encoding="utf-8") if l.strip()])
for c in ["event_time", "source_time", "planned_time"]:
    df[c] = pd.to_datetime(df[c], utc=True)

print(f, "-", len(df), "messages")
print("event-time span:", df.event_time.max() - df.event_time.min())
print("null station_id:", df.station_id.isna().sum(), f"({df.station_id.isna().mean():.1%})")
print("duplicates:", df.duplicated(["service_date", "trip_id", "stop_sequence"]).sum())
gap = (df.source_time - df.event_time).dt.total_seconds()
print("source - event gap (s):", gap.describe().round(1).to_dict())
print("delay_sec:", df.delay_sec.describe().round(1).to_dict())
print(df.groupby(df.event_time.dt.tz_convert("Europe/Zurich").dt.floor("15min")).size())