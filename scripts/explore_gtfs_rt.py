"""
Part 2 - first look at the live GTFS-Realtime feed (trip updates).

Calls the API once, saves the raw answer in data/stream_sample/explore/ and prints
what we need to design the stream: timestamps, number of trips and stops, the
format of the station IDs, the delays, and whether the IDs match Part 1.

Needs the API key in the environment: GTFS_RT_API_KEY (put it in the .env file,
never in Git).

  docker compose run --rm pipeline python scripts/explore_gtfs_rt.py
"""
import json
import os
import statistics
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import requests

URL = os.environ.get("GTFS_RT_URL", "https://api.opentransportdata.swiss/la/gtfs-rt")
KEY = os.environ.get("GTFS_RT_API_KEY", "")
ROOT = Path(__file__).resolve().parents[1]
OUT_DIR = ROOT / "data" / "stream_sample" / "explore"
STATIONS = ROOT / "data" / "parquet" / "stations_clean"
ZURICH = ZoneInfo("Europe/Zurich")


def get(d, *names):
    """Read a field written in camelCase or snake_case."""
    for n in names:
        if isinstance(d, dict) and n in d:
            return d[n]
    return None


def call_api():
    if not KEY:
        sys.exit("No API key: set GTFS_RT_API_KEY in the .env file.")
    for auth in (f"Bearer {KEY}", KEY):
        r = requests.get(URL, params={"format": "JSON"}, timeout=60,
                         headers={"Authorization": auth, "Accept": "application/json"})
        if r.status_code != 401:
            break
    print(f"HTTP {r.status_code}, {len(r.content)/1e6:.1f} MB, content-type {r.headers.get('Content-Type')}")
    if r.status_code == 429:
        sys.exit("Too many calls (limit: 5 per minute). Wait one minute and try again.")
    r.raise_for_status()
    return r


def to_local(ts):
    if ts in (None, ""):
        return None
    return datetime.fromtimestamp(int(ts), tz=timezone.utc).astimezone(ZURICH)


def main():
    r = call_api()
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(ZURICH).strftime("%Y-%m-%dT%H-%M-%S")
    raw_file = OUT_DIR / f"gtfs_rt_{stamp}.json"
    raw_file.write_bytes(r.content)
    print(f"Raw answer saved: {raw_file.relative_to(ROOT)}")

    try:
        feed = r.json()
    except ValueError:
        sys.exit("The answer is not JSON (probably protobuf). Tell us and we adapt the script.")

    header = get(feed, "header") or {}
    feed_time = to_local(get(header, "timestamp"))
    entities = get(feed, "entity") or []
    print(f"\nFeed time (header.timestamp): {feed_time}")
    print(f"Entities: {len(entities):,}")
    print(f"Top-level keys: {list(feed.keys())}, header keys: {list(header.keys())}")

    trips = [get(e, "tripUpdate", "trip_update") for e in entities]
    trips = [t for t in trips if t]
    print(f"Trip updates: {len(trips):,}")
    if not trips:
        sys.exit("No trip updates found: look at the saved file.")

    print("\nOne example (first trip update, first 2 stops):")
    example = dict(trips[0])
    stus = get(example, "stopTimeUpdate", "stop_time_update") or []
    example["stopTimeUpdate"] = stus[:2]
    example.pop("stop_time_update", None)
    print(json.dumps(example, indent=2, ensure_ascii=False)[:2500])

    stop_ids, delays, n_stops, n_time, n_past, relations = [], [], 0, 0, 0, Counter()
    trip_relations, route_ids = Counter(), Counter()
    for t in trips:
        trip = get(t, "trip") or {}
        trip_relations[get(trip, "scheduleRelationship", "schedule_relationship") or "SCHEDULED"] += 1
        route_ids[str(get(trip, "routeId", "route_id"))[:12]] += 1
        for s in get(t, "stopTimeUpdate", "stop_time_update") or []:
            n_stops += 1
            stop_ids.append(str(get(s, "stopId", "stop_id")))
            relations[get(s, "scheduleRelationship", "schedule_relationship") or "SCHEDULED"] += 1
            arr = get(s, "arrival") or {}
            if get(arr, "delay") is not None:
                delays.append(int(get(arr, "delay")) / 60)
            t_arr = get(arr, "time")
            if t_arr:
                n_time += 1
                if feed_time and to_local(t_arr) <= feed_time:
                    n_past += 1

    print(f"\nStop updates: {n_stops:,}  ({n_stops/len(trips):.1f} per trip)")
    print(f"  with an arrival time: {n_time:,}, of which already in the past: {n_past:,}")
    print(f"  stop schedule relationship: {dict(relations)}")
    print(f"Trip schedule relationship: {dict(trip_relations)}")
    print(f"Most frequent routeId beginnings: {route_ids.most_common(8)}")

    if delays:
        q = statistics.quantiles(delays, n=100, method="inclusive")
        print(f"\nArrival delay (min): n={len(delays):,}, min {min(delays):.1f}, median {statistics.median(delays):.2f}, "
              f"p95 {q[94]:.1f}, max {max(delays):.1f}")

    print(f"\nStation ID examples: {stop_ids[:8]}")
    first_part = [s.split(":")[0] for s in stop_ids]
    seven = [s for s in first_part if s.isdigit() and len(s) == 7]
    swiss = [s for s in seven if s.startswith("85")]
    print(f"IDs whose first part has 7 digits: {len(seven)/len(stop_ids):.1%}, of which Swiss (85...): "
          f"{len(swiss)/max(len(seven),1):.1%}")

    if STATIONS.exists():
        import pandas as pd
        known = set(pd.read_parquet(STATIONS, columns=["station_id"])["station_id"].astype(str))
        ids = set(swiss)
        print(f"Match with Part 1 station list: {len(ids & known):,} of {len(ids):,} distinct stations "
              f"({len(ids & known)/max(len(ids),1):.1%})")
    else:
        print("(Part 1 station list not found here: run Part 1 first to check the IDs.)")


if __name__ == "__main__":
    main()