import glob, gzip, json
import pandas as pd

f = sorted(glob.glob("stream_sample/live_*.jsonl.gz"))[-1]
df = pd.DataFrame([json.loads(l) for l in gzip.open(f, "rt", encoding="utf-8") if l.strip()])
df["gap"] = (pd.to_datetime(df.source_time, utc=True) - pd.to_datetime(df.event_time, utc=True)).dt.total_seconds()
print("gap quantiles (s):", df.gap.quantile([.5, .9, .95, .99, .999, 1]).round(0).to_dict())
print("delay >= 1800 s:", (df.delay_sec >= 1800).sum(), "| exactly 3600:", (df.delay_sec == 3600).sum(), "| < -300:", (df.delay_sec < -300).sum())
print("on time (<180 s):", f"{(df.delay_sec < 180).mean():.1%}")
print(df[df.delay_sec >= 1800][["line", "station_id", "delay_sec"]].head(10))