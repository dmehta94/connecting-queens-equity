"""
Missing service: scheduled buses against observed buses, per 15-minute sweep.

For each sweep, route, and direction, count the trips the GTFS schedule puts on
the road and the distinct buses observed, both away from the terminals. No bus
is matched to a trip. Shortfall and surplus are clipped separately in each
sweep, so a surplus never offsets a shortfall.

A route or date with no full schedule is unscored (blank), never zero.
"""
from datetime import date, timedelta

import pandas as pd

TZ = "America/New_York"
SWEEP = "15min"
DAY_SECONDS = 86400
OVERNIGHT_SUFFIX = "-BM"
MIN_SCHEDULED = 20
BANDS = {"all_day": (0, 24), "midday": (10, 14)}
KEY = ["route_id", "direction_id"]
STOP_LABEL = "route-level value shown at this stop"


def trip_spans(stop_times: pd.DataFrame, trips: pd.DataFrame) -> pd.DataFrame:
    """
    Reduce stop times to one row per trip.

    Args:
        stop_times: `trip_id`, `stop_sequence`, `arrival`, `departure` (seconds
            after the service day's start).
        trips: `trip_id`, `route_id`, `direction_id`, `service_id`.

    Returns:
        pd.DataFrame: the trips columns plus `start` (departure from the first
        stop), `penult` (arrival at the second-to-last stop), and `finish`
        (arrival at the last stop).
    """
    ordered = stop_times.sort_values(["trip_id", "stop_sequence"])
    grouped = ordered.groupby("trip_id")
    position = grouped.cumcount()
    size = grouped["trip_id"].transform("size")
    spans = pd.DataFrame({
        "start": ordered[position == 0].set_index("trip_id")["departure"],
        "penult": ordered[position == size - 2].set_index("trip_id")["arrival"],
        "finish": ordered[position == size - 1].set_index("trip_id")["arrival"],
    })
    return trips.merge(spans, left_on="trip_id", right_index=True)
