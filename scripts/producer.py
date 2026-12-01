"""
Part 2 - producer: train arrivals -> Kafka topic train-stops.

Two modes, same messages:

  live    calls the GTFS-Realtime API every 30 s (rate limit: 5 calls/min), keeps the
          train stops, computes when each train arrives:
              event time = planned time (timetable) + delay (live API)
          and sends the stops where the train arrived since the previous call (once per
          trip and stop). Every message is also recorded in stream_sample/live_*.jsonl.gz,
          the sample that the replay mode can resend.
  replay  resends a recorded file in the same order and at a chosen speed
          (--speed 60 = one hour of data per minute). The original times are kept.

Message (JSON), one per train arrival:
  event_time    when the train arrived (from the source: planned + delay)
  source_time   when the API published this information (header.timestamp)
  station_id    Part 1 station ID (e.g. 8507000 = Bern), plus stop_id, trip_id,
                service_date, stop_sequence, line, operator, planned_time, delay_sec

Experiments (replay mode): --late-fraction, --late-minutes, --duplicate-fraction,
--malformed-fraction inject late, duplicated and broken messages.

  docker compose run --rm pipeline python scripts/producer.py --mode live --minutes 90
  docker compose run --rm pipeline python scripts/producer.py --mode replay --speed 60
  docker compose run --rm pipeline python scripts/producer.py --mode live --dry-run --minutes 2
"""
import argparse
import gzip
import heapq
import json
import os
import random
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd
import requests

ROOT = Path(__file__).resolve().parents[1]
TIMETABLE = ROOT / "data" / "gtfs" / "rail_stop_times"
SAMPLE_DIR = ROOT / "stream_sample"
RAW_DIR = ROOT / "data" / "stream_raw"
API_URL = os.environ.get("GTFS_RT_URL", "https://api.opentransportdata.swiss/la/gtfs-rt")
TOPIC = "train-stops"
ZURICH = ZoneInfo("Europe/Zurich")
MIN_INTERVAL = 15            # seconds; the API allows 5 calls per minute


def iso(epoch):
    return datetime.fromtimestamp(int(epoch), tz=ZURICH).isoformat()


# ---------------------------------------------------------------- Kafka
def make_sender(dry_run):
    if dry_run:
        return (lambda key, value: print("  ", value.decode()[:250])), (lambda: None)
    from confluent_kafka import Producer
    p = Producer({"bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"), "linger.ms": 50})

    def send(key, value):
        while True:
            try:
                p.produce(TOPIC, key=key, value=value)
                break
            except BufferError:
                p.poll(0.5)
        p.poll(0)
    return send, (lambda: p.flush(30))


# ---------------------------------------------------------------- live mode
def load_timetable(days):
    if not TIMETABLE.exists():
        sys.exit("No timetable: run src/prepare_timetable.py first.")
    tt = pd.read_parquet(TIMETABLE, columns=["service_date", "trip_id", "stop_sequence", "stop_id",
                                              "arrival_sec", "departure_sec", "station_id", "line", "agency_id"])
    tt["service_date"] = tt["service_date"].astype(str)
    tt = tt[tt["service_date"].isin([d.isoformat() for d in days])]
    if tt.empty:
        sys.exit(f"The timetable has no trips for {[d.isoformat() for d in days]}: "
                 "run src/prepare_timetable.py for these days.")
    tt["planned_sec"] = tt["arrival_sec"].fillna(tt["departure_sec"])
    midnight = pd.to_datetime(tt["service_date"]).dt.tz_localize(ZURICH)
    epoch0 = pd.Timestamp("1970-01-01", tz="UTC")
    tt["planned_epoch"] = (midnight - epoch0) // pd.Timedelta(seconds=1) + tt["planned_sec"]
    return tt[["service_date", "trip_id", "stop_sequence", "stop_id", "station_id", "line", "agency_id",
               "planned_epoch"]]


def call_api(key):
    for auth in (f"Bearer {key}", key):
        r = requests.get(API_URL, params={"format": "JSON"}, timeout=90,
                         headers={"Authorization": auth, "Accept": "application/json"})
        if r.status_code != 401:
            break
    if r.status_code == 429:
        return None, "rate limit (429)"
    r.raise_for_status()
    return r, None


def stop_updates(feed, trip_ids):
    """One row per (train trip, stop) of the live answer, with its delay."""
    rows, cancelled = [], 0
    for e in feed.get("entity", []):
        tu = e.get("tripUpdate")
        if not tu:
            continue
        trip = tu.get("trip", {})
        tid = trip.get("tripId")
        if tid not in trip_ids:
            continue
        if trip.get("scheduleRelationship") == "CANCELED":
            cancelled += 1
            continue
        sd = trip.get("startDate", "")
        sd = f"{sd[:4]}-{sd[4:6]}-{sd[6:]}" if len(sd) == 8 else None
        for s in tu.get("stopTimeUpdate", []):
            if s.get("scheduleRelationship") == "SKIPPED":
                continue
            arr, dep = s.get("arrival") or {}, s.get("departure") or {}
            delay = arr.get("delay", dep.get("delay"))
            if delay is None or sd is None:
                continue
            rows.append((sd, tid, int(s.get("stopSequence", -1)), int(delay)))
    return pd.DataFrame(rows, columns=["service_date", "trip_id", "stop_sequence", "delay_sec"]), cancelled


def run_live(args, send, flush):
    key = os.environ.get("GTFS_RT_API_KEY", "")
    if not key and not args.fake_feed:
        sys.exit("No API key: set GTFS_RT_API_KEY in the .env file.")
    interval = max(args.interval, MIN_INTERVAL)
    today = datetime.now(ZURICH).date()
    tt = load_timetable([today - timedelta(1), today])
    trip_ids = set(tt["trip_id"])
    print(f"Timetable: {len(tt):,} train stops, {len(trip_ids):,} trips ({today - timedelta(1)} and {today})")

    SAMPLE_DIR.mkdir(exist_ok=True)
    record = SAMPLE_DIR / f"live_{datetime.now(ZURICH):%Y-%m-%d_%H%M}.jsonl.gz"
    if args.save_raw:
        RAW_DIR.mkdir(parents=True, exist_ok=True)
    print(f"Recording the messages in {record.relative_to(ROOT)}; one call every {interval} s")

    sent, prev_t, total, polls = {}, None, 0, 0
    stop_at = time.monotonic() + args.minutes * 60 if args.minutes else None
    try:
        while stop_at is None or time.monotonic() < stop_at:
            started = time.monotonic()
            if args.fake_feed:
                feed, raw = args.fake_feed(polls), None
            else:
                r, err = call_api(key)
                if err:
                    print(f"  {datetime.now(ZURICH):%H:%M:%S} {err}: waiting 60 s")
                    time.sleep(60)
                    continue
                raw, feed = r.content, r.json()
            polls += 1
            t = int(feed.get("header", {}).get("timestamp", 0))
            if prev_t is not None and t <= prev_t:
                print(f"  {iso(t)} same feed as before, skipped")
            else:
                if raw is not None and args.save_raw:
                    with gzip.open(RAW_DIR / f"gtfs_rt_{t}.json.gz", "wb") as f:
                        f.write(raw)
                ups, cancelled = stop_updates(feed, trip_ids)
                m = ups.merge(tt, on=["service_date", "trip_id", "stop_sequence"], how="inner")
                m["event_epoch"] = m["planned_epoch"] + m["delay_sec"]
                lower = prev_t if prev_t is not None else t - interval
                arrived = m[(m["event_epoch"] > lower) & (m["event_epoch"] <= t)]
                new = 0
                with gzip.open(record, "at", encoding="utf-8") as rec:
                    for r in arrived.itertuples(index=False):
                        k = (r.service_date, r.trip_id, r.stop_sequence)
                        if k in sent:
                            continue
                        sent[k] = t
                        msg = {"event_time": iso(r.event_epoch), "source_time": iso(t),
                               "station_id": None if pd.isna(r.station_id) else int(r.station_id),
                               "stop_id": r.stop_id, "trip_id": r.trip_id, "service_date": r.service_date,
                               "stop_sequence": int(r.stop_sequence), "line": r.line, "operator": r.agency_id,
                               "planned_time": iso(r.planned_epoch), "delay_sec": int(r.delay_sec)}
                        line = json.dumps(msg, ensure_ascii=False)
                        rec.write(line + "\n")
                        send(str(msg["station_id"]).encode(), line.encode("utf-8"))
                        new += 1
                flush()
                total += new
                for k in [k for k, v in sent.items() if v < t - 6 * 3600]:
                    del sent[k]
                print(f"  {iso(t)}  train stop updates: {len(m):,}  arrived and sent: {new:,}  "
                      f"cancelled trips: {cancelled}  total: {total:,}")
                prev_t = t
            if args.fake_feed and polls >= args.fake_polls:
                break
            time.sleep(max(0.0, interval - (time.monotonic() - started)) if not args.fake_feed else 0)
    except KeyboardInterrupt:
        print("Stopped by the user.")
    flush()
    print(f"Done: {polls} calls, {total:,} train arrivals sent and recorded in {record.relative_to(ROOT)}")


# ---------------------------------------------------------------- replay mode
def run_replay(args, send, flush):
    path = args.file or next(iter(sorted(SAMPLE_DIR.glob("live_*.jsonl.gz"), reverse=True)), None)
    if not path or not Path(path).exists():
        sys.exit("No recorded sample in stream_sample/: record one with --mode live first.")
    with gzip.open(path, "rt", encoding="utf-8") as f:
        msgs = [json.loads(line) for line in f if line.strip()]
    # same order as when they were recorded: by publication time of the source
    msgs.sort(key=lambda m: m["source_time"])
    times = [datetime.fromisoformat(m["source_time"]) for m in msgs]
    span = (times[-1] - times[0]).total_seconds()
    print(f"Replaying {len(msgs):,} messages from {Path(path).name}: {times[0]} -> {times[-1]} "
          f"({span/60:.0f} min of data) at speed x{args.speed:g}, about {span/args.speed/60:.1f} min")

    rnd = random.Random(args.seed)
    late, counts = [], {"sent": 0, "late": 0, "duplicate": 0, "malformed": 0}
    t0, w0 = times[0], time.monotonic()
    for i, (m, ts) in enumerate(zip(msgs, times)):
        if not args.dry_run:
            delay = w0 + (ts - t0).total_seconds() / args.speed - time.monotonic()
            if delay > 0:
                time.sleep(delay)
        while late and late[0][0] <= ts:
            _, _, k, v = heapq.heappop(late)
            send(k, v)
            counts["sent"] += 1
        k, v = str(m.get("station_id")).encode(), json.dumps(m, ensure_ascii=False).encode("utf-8")
        if args.malformed_fraction and rnd.random() < args.malformed_fraction:
            send(k, v[: len(v) // 2])
            counts["malformed"] += 1
        if args.late_fraction and rnd.random() < args.late_fraction:
            heapq.heappush(late, (ts + timedelta(minutes=args.late_minutes), i, k, v))
            counts["late"] += 1
            continue
        send(k, v)
        counts["sent"] += 1
        if args.duplicate_fraction and rnd.random() < args.duplicate_fraction:
            send(k, v)
            counts["duplicate"] += 1
        if counts["sent"] % 2000 == 0:
            print(f"  {counts['sent']:,} sent, data time now {ts:%H:%M:%S}")
    while late:
        _, _, k, v = heapq.heappop(late)
        send(k, v)
        counts["sent"] += 1
    flush()
    print(f"Done in {(time.monotonic() - w0)/60:.1f} min: {counts}")


def main():
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument("--mode", choices=["live", "replay"], required=True)
    a.add_argument("--minutes", type=float, help="live: stop after N minutes (default: until Ctrl+C)")
    a.add_argument("--interval", type=int, default=30, help="live: seconds between API calls (min 15)")
    a.add_argument("--save-raw", action="store_true", help="live: also keep the raw API answers (big)")
    a.add_argument("--file", type=Path, help="replay: recorded file (default: the newest in stream_sample/)")
    a.add_argument("--speed", type=float, default=60, help="replay: seconds of data per real second")
    a.add_argument("--late-fraction", type=float, default=0.0)
    a.add_argument("--late-minutes", type=float, default=20)
    a.add_argument("--duplicate-fraction", type=float, default=0.0)
    a.add_argument("--malformed-fraction", type=float, default=0.0)
    a.add_argument("--seed", type=int, default=42)
    a.add_argument("--dry-run", action="store_true", help="print the messages instead of sending them")
    args = a.parse_args()
    args.fake_feed, args.fake_polls = None, 0
    send, flush = make_sender(args.dry_run)
    run_live(args, send, flush) if args.mode == "live" else run_replay(args, send, flush)


if __name__ == "__main__":
    main()
