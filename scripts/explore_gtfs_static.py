"""
Part 2 - check that the planned timetable (GTFS static) matches the live API.

The live API gives a delay per trip and stop, but almost never the time. The
timetable gives the planned time of every stop of every trip. Real arrival time =
planned time + delay. This only works if the trip IDs and stop IDs of the live API
exist in the timetable: this script measures that.

  1. downloads the latest GTFS static timetable (about 170 MB) into data/gtfs/
  2. reads routes, trips and stops (not the big stop_times file yet)
  3. compares them with the live API answer saved by explore_gtfs_rt.py
     (data/stream_sample/explore/gtfs_rt_*.json): no new API call

  docker compose run --rm pipeline python scripts/explore_gtfs_static.py
"""
import csv
import io
import json
import re
import sys
import zipfile
from collections import Counter
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[1]
GTFS_DIR = ROOT / "data" / "gtfs"
GTFS_ZIP = GTFS_DIR / "gtfs_static.zip"
RT_DIR = ROOT / "data" / "stream_sample" / "explore"
CKAN = "https://ckan.opendata.swiss/api/3/action/package_show"
DATASET = "fahrplan-2026-gtfs2020"
HEADERS = {"User-Agent": "DISS-DPA student project (Swiss rail reliability)"}
RAIL_TYPES = {2} | set(range(100, 118))     # GTFS route_type for trains


def latest_gtfs_url():
    r = requests.get(CKAN, params={"id": DATASET}, headers=HEADERS, timeout=60)
    r.raise_for_status()
    zips = []
    for x in r.json()["result"]["resources"]:
        url = x.get("url", "")
        m = re.search(r"(\d{8})\.zip$", url.lower())      
        if m:
            zips.append((m.group(1), url))
    if not zips:
        sys.exit("No GTFS zip found in the catalogue.")
    print("Timetable versions in the catalogue: " + ", ".join(d for d, _ in sorted(zips)[-5:]))
    return max(zips)[1]                                 # the most recent date


def download():
    """Download the newest timetable version, unless we already have it.
    Trip IDs are renumbered in each version, so the timetable must match the live feed."""
    version_file = GTFS_DIR / "gtfs_static.version"
    have = version_file.read_text().strip() if version_file.exists() and GTFS_ZIP.exists() else None
    try:
        url = latest_gtfs_url()
    except Exception as e:
        if GTFS_ZIP.exists():
            print(f"Catalogue not reachable ({e}): keeping {GTFS_ZIP.relative_to(ROOT)} (version {have or 'unknown'})")
            return
        raise
    latest = re.search(r"(\d{8})\.zip$", url.lower()).group(1)
    if have == latest:
        print(f"Timetable already downloaded: {GTFS_ZIP.relative_to(ROOT)} (version {latest}, the newest)")
        return
    print(f"Downloading version {latest} (you had: {have or 'none or unknown'}): {url}")
    GTFS_DIR.mkdir(parents=True, exist_ok=True)
    tmp = GTFS_ZIP.with_suffix(".part")
    with requests.get(url, headers=HEADERS, stream=True, timeout=120) as r:
        r.raise_for_status()
        done = 0
        with open(tmp, "wb") as f:
            for chunk in r.iter_content(8 * 1024 * 1024):
                f.write(chunk)
                done += len(chunk)
                print(f"\r  {done/1e6:,.0f} MB", end="", flush=True)
    print()
    tmp.replace(GTFS_ZIP)
    version_file.write_text(latest)


def rows(z, name):
    with z.open(name) as f:
        yield from csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig"))


def main():
    download()
    with zipfile.ZipFile(GTFS_ZIP) as z:
        print("\nFiles in the timetable:")
        for i in z.infolist():
            print(f"  {i.filename:<22} {i.file_size/1e6:8.1f} MB")

        route_type = {r["route_id"]: int(r["route_type"]) for r in rows(z, "routes.txt")}
        print(f"\nRoutes: {len(route_type):,}; route types: {Counter(route_type.values()).most_common(10)}")

        trip_route = {}
        for r in rows(z, "trips.txt"):
            trip_route[r["trip_id"]] = r["route_id"]
        print(f"Trips: {len(trip_route):,}; examples: {list(trip_route)[:3]}")

        stop_ids = [r["stop_id"] for r in rows(z, "stops.txt")]
        print(f"Stops: {len(stop_ids):,}; examples: {stop_ids[:3]} ... {stop_ids[-3:]}")
    stop_set = set(stop_ids)

    rt_files = sorted(RT_DIR.glob("gtfs_rt_*.json"))
    if not rt_files:
        sys.exit("\nNo saved live API answer: run scripts/explore_gtfs_rt.py first.")
    feed = json.loads(rt_files[-1].read_text(encoding="utf-8"))
    print(f"\nLive API answer used: {rt_files[-1].name}")

    trips = [e["tripUpdate"] for e in feed.get("entity", []) if "tripUpdate" in e]
    rt_trip_ids = [t["trip"].get("tripId") for t in trips]
    matched = [tid for tid in rt_trip_ids if tid in trip_route]
    print(f"Live trips: {len(rt_trip_ids):,}, found in the timetable: {len(matched):,} "
          f"({len(matched)/max(len(rt_trip_ids),1):.1%})")
    types = Counter(route_type.get(trip_route[tid]) for tid in matched)
    rail = sum(n for t, n in types.items() if t in RAIL_TYPES)
    print(f"  route types of the matched trips: {types.most_common(10)}")
    print(f"  of which trains: {rail:,}")
    print(f"  live trip IDs NOT found, examples: {[t for t in rt_trip_ids if t not in trip_route][:5]}")

    rt_stops = [s.get("stopId") for t in trips for s in t.get("stopTimeUpdate", [])]
    found = sum(1 for s in rt_stops if s in stop_set)
    print(f"\nLive stop updates: {len(rt_stops):,}, stop ID found in the timetable: {found:,} "
          f"({found/max(len(rt_stops),1):.1%})")
    print(f"  live stop IDs NOT found, examples: {[s for s in rt_stops if s not in stop_set][:5]}")


if __name__ == "__main__":
    main()