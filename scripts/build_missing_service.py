"""
Build the missing service lookups for Queens routes and stops.

For each date in the window, resolves the schedule from calendar.txt and
calendar_dates.txt, reads that date's vehicle positions and collection log from
BigQuery, and writes two CSVs to data/derived/ (gitignored), so nothing is
public before the workshop reveal:

    missing_service_route_day.csv
    missing_service_stop_day.csv

Stop rows copy their route's values; nothing stop-specific is measured.
Reads BigQuery only; writes nothing to it.

Usage:
    venv\\Scripts\\python scripts/build_missing_service.py
    venv\\Scripts\\python scripts/build_missing_service.py --start 2026-10-01 --end 2026-12-19
"""

import argparse
import sys
import zipfile
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
from google.cloud import bigquery

from service_snapshots import FEEDS, SHUTTLES, _read, _seconds, active_service_ids

ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT / "src"))

import missing_service as ms  # noqa: E402
from proximity import load_queens_stops  # noqa: E402

DERIVED = ROOT / "data" / "derived"
ROUTE_OUTPUT = DERIVED / "missing_service_route_day.csv"
STOP_OUTPUT = DERIVED / "missing_service_stop_day.csv"
PROJECT_ID = "connecting-queens-equity"
DATASET = f"{PROJECT_ID}.connecting_queens_equity"


def load_feed(zip_path: Path) -> dict:
    """
    Read one GTFS zip into the frames the measure needs, Queens routes only.
    """
    with zipfile.ZipFile(zip_path) as zf:
        trips = _read(zf, "trips.txt",
                      usecols=["route_id", "trip_id", "service_id", "direction_id"])
        calendar = _read(zf, "calendar.txt")
        calendar_dates = _read(zf, "calendar_dates.txt")
        stop_times = _read(
            zf, "stop_times.txt",
            usecols=["trip_id", "arrival_time", "departure_time",
                     "stop_id", "stop_sequence"])

    trips = trips[trips["route_id"].str.startswith("Q")
                  & ~trips["route_id"].isin(SHUTTLES)]
    stop_times = stop_times[stop_times["trip_id"].isin(trips["trip_id"])].copy()
    stop_times["stop_sequence"] = stop_times["stop_sequence"].astype(int)
    stop_times["arrival"] = _seconds(stop_times["arrival_time"])
    stop_times["departure"] = _seconds(stop_times["departure_time"])

    pairs = stop_times[["trip_id", "stop_id"]].merge(
        trips[["trip_id"] + ms.KEY], on="trip_id")

    return {
        "calendar": calendar,
        "calendar_dates": calendar_dates,
        "spans": ms.trip_spans(stop_times, trips),
        "terminals": ms.terminal_stops(stop_times, trips),
        "stop_pairs": pairs[["stop_id"] + ms.KEY].drop_duplicates(),
        "route_dirs": trips[ms.KEY].drop_duplicates(),
    }


def read_day(client: bigquery.Client, day: date) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Read one local date's vehicle rows and collection log.

    route_id is cut to the GTFS form ('MTA NYCT_Q44+' to 'Q44+'), and
    next_stop_ref to the stop number.
    """
    window = (
        f"{{column}} >= TIMESTAMP('{day}', '{ms.TZ}') "
        f"AND {{column}} < TIMESTAMP('{day + timedelta(days=1)}', '{ms.TZ}')")

    vehicles = client.query(f"""
        SELECT REGEXP_EXTRACT(route_id, r'_(.+)$') AS route_id,
               direction_ref AS direction_id,
               REGEXP_EXTRACT(next_stop_ref, r'([^_]+)$') AS next_stop_id,
               vehicle_id, collected_at
        FROM `{DATASET}.vehicle_positions`
        WHERE {window.format(column='collected_at')}
    """).to_dataframe()
    log = client.query(f"""
        SELECT swept_at, duration_seconds, fetch_errors
        FROM `{DATASET}.collection_log`
        WHERE {window.format(column='swept_at')}
    """).to_dataframe()
    return vehicles, log


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[1])
    parser.add_argument("--start", default="2026-10-01", type=date.fromisoformat)
    parser.add_argument("--end", default="2026-12-19", type=date.fromisoformat)
    args = parser.parse_args()

    client = bigquery.Client(project=PROJECT_ID)
    feeds = [load_feed(path) for path in FEEDS.values()]

    routes = client.query(f"SELECT route_id FROM `{DATASET}.routes`").to_dataframe()
    all_routes = set(routes["route_id"].str.split("_", n=1).str[1])
    scheduled_dirs = pd.concat([f["route_dirs"] for f in feeds], ignore_index=True)
    missing_routes = sorted(all_routes - set(scheduled_dirs["route_id"]))
    unscheduled = pd.DataFrame(
        [(r, d) for r in missing_routes for d in ["0", "1"]], columns=ms.KEY)
    route_dirs = pd.concat([scheduled_dirs, unscheduled], ignore_index=True)
    print(f"{len(all_routes)} routes; {len(missing_routes)} with no schedule: "
          f"{', '.join(missing_routes)}")

    results = []
    day = args.start
    while day <= args.end:
        schedules = []
        for feed in feeds:
            calendars = feed["calendar"], feed["calendar_dates"]
            schedule = ms.day_schedule(
                feed["spans"], day,
                active_service_ids(*calendars, day),
                active_service_ids(*calendars, day - timedelta(days=1)))
            if schedule is not None:
                schedules.append((feed, *schedule))

        scored = []
        if schedules:
            vehicles, log = read_day(client, day)
            for feed, trips, scored_from in schedules:
                if log.empty:
                    continue
                moments = ms.build_moments(log, vehicles, feed["route_dirs"])
                moments = moments[moments["t"] >= scored_from]
                observed = ms.count_observed(vehicles, feed["terminals"])
                scored.append(ms.score_sweeps(moments, trips, observed))

        sweeps = (pd.concat(scored, ignore_index=True) if scored
                  else pd.DataFrame(columns=["t"]))
        results.append(ms.summarize_day(sweeps, route_dirs, day))
        print(f"  {day}: {len(sweeps)} route-direction-sweeps")
        day += timedelta(days=1)

    route_day = pd.concat(results, ignore_index=True)

    queens = set(load_queens_stops()["stop_id"])
    pairs = pd.concat([f["stop_pairs"] for f in feeds]).drop_duplicates()
    pairs = pairs[pairs["stop_id"].isin(queens)]
    stops = ms.stop_lookup(route_day, pairs)

    DERIVED.mkdir(parents=True, exist_ok=True)
    route_day.to_csv(ROUTE_OUTPUT, index=False)
    stops.to_csv(STOP_OUTPUT, index=False)

    print(f"\nWrote {len(route_day)} rows to {ROUTE_OUTPUT}")
    print(f"Wrote {len(stops)} rows to {STOP_OUTPUT} "
          f"({stops['stop_id'].nunique()} stops, {len(pairs)} stop-route-directions)")
    print(route_day.groupby(["time_band", "status"]).size().to_string())


if __name__ == "__main__":
    main()
