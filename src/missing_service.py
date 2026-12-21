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


def terminal_stops(stop_times: pd.DataFrame, trips: pd.DataFrame) -> set:
    """
    Find the stops that only ever begin or end a trip.

    A stop that ends one pattern but is a middle stop of another (a short turn)
    is not a terminal.

    Args:
        stop_times: `trip_id`, `stop_id`, `stop_sequence`.
        trips: `trip_id`, `route_id`, `direction_id`.

    Returns:
        set: (route_id, direction_id, stop_id) tuples.
    """
    ordered = stop_times.sort_values(["trip_id", "stop_sequence"])
    grouped = ordered.groupby("trip_id")
    position = grouped.cumcount()
    size = grouped["trip_id"].transform("size")
    ordered = ordered.assign(edge=(position == 0) | (position == size - 1))
    merged = ordered.merge(trips[["trip_id"] + KEY], on="trip_id")

    def keys(rows):
        return set(zip(rows["route_id"], rows["direction_id"], rows["stop_id"]))

    return keys(merged[merged["edge"]]) - keys(merged[~merged["edge"]])


def has_full_schedule(service_ids: set) -> bool:
    """
    Say whether a date's active service_ids describe a whole day.

    A date with no service_ids, or only overnight ("-BM") ones, does not.
    """
    return any(not s.endswith(OVERNIGHT_SUFFIX) for s in service_ids)


def service_start(day: date) -> pd.Timestamp:
    """
    The moment GTFS times count from: noon minus 12 hours, New York time.

    This differs from midnight on the days the clocks change.
    """
    noon = pd.Timestamp(f"{day.isoformat()} 12:00").tz_localize(TZ)
    return noon.tz_convert("UTC") - pd.Timedelta(hours=12)


def day_schedule(
        spans: pd.DataFrame,
        day: date,
        active_today: set,
        active_previous: set
) -> tuple[pd.DataFrame, pd.Timestamp] | None:
    """
    Put one feed's trips for a calendar date on the clock.

    Trips from the previous service date are included, for those that run past
    midnight.

    Args:
        spans: Output of trip_spans for one feed.
        day: The local calendar date.
        active_today: service_ids in effect on `day`.
        active_previous: service_ids in effect the day before.

    Returns:
        None if `day` has no full schedule. Otherwise the trips, with UTC
        `start_at`, `penult_at`, and `finish_at`, and the earliest UTC moment
        that can be scored. That moment is later than the start of the day when
        the previous date has no full schedule.
    """
    if not has_full_schedule(active_today):
        return None

    previous_full = has_full_schedule(active_previous)
    parts = [(day, active_today)]
    if previous_full:
        parts.append((day - timedelta(days=1), active_previous))

    frames = []
    for service_date, active in parts:
        trips = spans[spans["service_id"].isin(active)].copy()
        base = service_start(service_date)
        for column in ["start", "penult", "finish"]:
            trips[f"{column}_at"] = base + pd.to_timedelta(trips[column], unit="s")
        frames.append(trips)

    scored_from = pd.Timestamp(day).tz_localize(TZ).tz_convert("UTC")
    if not previous_full:
        spill = max(0, int(spans["finish"].max()) - DAY_SECONDS)
        scored_from = service_start(day) + pd.Timedelta(seconds=spill)

    return pd.concat(frames, ignore_index=True), scored_from


def build_moments(
        log: pd.DataFrame,
        vehicles: pd.DataFrame,
        route_dirs: pd.DataFrame
) -> pd.DataFrame:
    """
    One row per logged sweep, route, and direction, with the moment observed.

    The moment is the median `collected_at` of the route's rows in the sweep,
    or the middle of the sweep if the route has none. A route with no rows in a
    sweep that had fetch errors is dropped, because its fetch may have failed.

    Args:
        log: `swept_at`, `duration_seconds`, `fetch_errors` (timestamps in UTC).
        vehicles: `route_id`, `collected_at`.
        route_dirs: `route_id`, `direction_id`.

    Returns:
        pd.DataFrame: `sweep`, `route_id`, `direction_id`, `t`.
    """
    log = log.assign(sweep=log["swept_at"].dt.floor(SWEEP))
    log = log.drop_duplicates("sweep")
    times = vehicles.assign(sweep=vehicles["collected_at"].dt.floor(SWEEP))
    times = times.groupby(["sweep", "route_id"])["collected_at"].median()
    times = times.rename("t").reset_index()

    moments = log.merge(route_dirs[KEY], how="cross")
    moments = moments.merge(times, on=["sweep", "route_id"], how="left")
    moments = moments[~(moments["t"].isna() & (moments["fetch_errors"] > 0))]
    middle = moments["swept_at"] + pd.to_timedelta(
        moments["duration_seconds"] / 2, unit="s")
    moments = moments.assign(t=moments["t"].fillna(middle))
    return moments[["sweep"] + KEY + ["t"]].reset_index(drop=True)


def count_scheduled(moments: pd.DataFrame, trips: pd.DataFrame) -> pd.Series:
    """
    Count trips on the road at each moment.

    A trip counts from leaving its first stop until it reaches its
    second-to-last stop.

    Args:
        moments: `route_id`, `direction_id`, `t` (UTC).
        trips: `route_id`, `direction_id`, `start_at`, `penult_at` (UTC).

    Returns:
        pd.Series: Counts, indexed like `moments`.
    """
    def utc(values):
        return values.dt.tz_convert("UTC").dt.tz_localize(None).to_numpy("datetime64[ns]")

    counts = pd.Series(0, index=moments.index, dtype=int)
    by_key = dict(tuple(trips.groupby(KEY)))
    for key, group in moments.groupby(KEY):
        if key not in by_key:
            continue
        starts = utc(by_key[key]["start_at"])
        ends = utc(by_key[key]["penult_at"])
        starts.sort()
        ends.sort()
        t = utc(group["t"])
        counts.loc[group.index] = (
            starts.searchsorted(t, "right") - ends.searchsorted(t, "right"))
    return counts


def count_observed(vehicles: pd.DataFrame, terminals: set) -> pd.DataFrame:
    """
    Count distinct buses per sweep, route, and direction, away from terminals.

    Buses with no next stop, or whose next stop is a terminal, are left out.

    Args:
        vehicles: `route_id`, `direction_id`, `next_stop_id`, `vehicle_id`,
            `collected_at`.
        terminals: Output of terminal_stops.

    Returns:
        pd.DataFrame: `sweep`, `route_id`, `direction_id`, `observed`.
    """
    keys = zip(vehicles["route_id"], vehicles["direction_id"], vehicles["next_stop_id"])
    at_terminal = pd.Series([k in terminals for k in keys], index=vehicles.index)
    kept = vehicles[vehicles["next_stop_id"].notna() & ~at_terminal]
    kept = kept.assign(sweep=kept["collected_at"].dt.floor(SWEEP))
    counts = kept.groupby(["sweep"] + KEY)["vehicle_id"].nunique()
    return counts.rename("observed").reset_index()


def score_sweeps(
        moments: pd.DataFrame,
        trips: pd.DataFrame,
        observed: pd.DataFrame
) -> pd.DataFrame:
    """
    Compare scheduled and observed buses in each sweep.

    Returns:
        pd.DataFrame: moments plus `scheduled`, `observed`, `shortfall`, and
        `surplus`, the last two each floored at zero.
    """
    sweeps = moments.assign(scheduled=count_scheduled(moments, trips))
    sweeps = sweeps.merge(observed, on=["sweep"] + KEY, how="left")
    sweeps["observed"] = sweeps["observed"].fillna(0).astype(int)
    difference = sweeps["scheduled"] - sweeps["observed"]
    sweeps["shortfall"] = difference.clip(lower=0)
    sweeps["surplus"] = (-difference).clip(lower=0)
    return sweeps


def sweeps_in_band(day: date, hours: tuple[int, int]) -> int:
    """The number of sweeps a local date should have between two clock hours."""
    start = pd.Timestamp(day).tz_localize(TZ)
    end = pd.Timestamp(day + timedelta(days=1)).tz_localize(TZ)
    times = pd.date_range(start, end, freq=SWEEP, inclusive="left")
    return int(((times.hour >= hours[0]) & (times.hour < hours[1])).sum())


def summarize_day(
        sweeps: pd.DataFrame,
        route_dirs: pd.DataFrame,
        day: date
) -> pd.DataFrame:
    """
    Sum one date's sweeps into a row per route, direction, and time band.

    Every route and direction in `route_dirs` gets a row. With no scored sweep
    it is "unscored" and its numbers are blank. With nothing scheduled it is
    "no_service", and under MIN_SCHEDULED scheduled sightings it is "too_few";
    both keep their counts and have blank shares.

    Args:
        sweeps: Output of score_sweeps for one date; may be empty.
        route_dirs: `route_id`, `direction_id`.
        day: The local calendar date.

    Returns:
        pd.DataFrame: One row per route, direction, and band.
    """
    totals = ["scheduled", "observed", "shortfall", "surplus"]
    hour = sweeps["t"].dt.tz_convert(TZ).dt.hour if len(sweeps) else None
    frames = []
    for band, hours in BANDS.items():
        rows = route_dirs[KEY].copy()
        if len(sweeps):
            inside = sweeps[(hour >= hours[0]) & (hour < hours[1])]
            summed = inside.groupby(KEY).agg(
                sweeps_used=("t", "size"),
                **{name: (name, "sum") for name in totals})
            rows = rows.merge(summed.reset_index(), on=KEY, how="left")
        else:
            rows = rows.assign(**{c: pd.NA for c in ["sweeps_used"] + totals})
        rows.insert(0, "date", day.isoformat())
        rows.insert(1, "day_type", "weekday" if day.weekday() < 5
                    else day.strftime("%A").lower())
        rows.insert(2, "time_band", band)
        rows["sweeps_expected"] = sweeps_in_band(day, hours)
        frames.append(rows)

    result = pd.concat(frames, ignore_index=True)
    for column in ["sweeps_used"] + totals:
        result[column] = result[column].astype("Int64")
    result["status"] = "scored"
    result.loc[result["scheduled"].fillna(0) < MIN_SCHEDULED, "status"] = "too_few"
    result.loc[result["scheduled"].fillna(-1) == 0, "status"] = "no_service"
    result.loc[result["sweeps_used"].isna(), "status"] = "unscored"
    result["sweeps_used"] = result["sweeps_used"].fillna(0)

    scored = result["status"] == "scored"
    for share, total in [("missing_share", "shortfall"), ("surplus_share", "surplus")]:
        result[share] = float("nan")
        result.loc[scored, share] = (
            result.loc[scored, total].astype(float)
            / result.loc[scored, "scheduled"].astype(float))

    return result[["date", "day_type", "time_band"] + KEY
                  + ["status", "sweeps_expected", "sweeps_used"] + totals
                  + ["missing_share", "surplus_share"]]


def stop_lookup(route_day: pd.DataFrame, stop_pairs: pd.DataFrame) -> pd.DataFrame:
    """
    Copy each route's values to the stops it serves, labeled as route-level.

    Args:
        route_day: Output of summarize_day.
        stop_pairs: `stop_id`, `route_id`, `direction_id`.

    Returns:
        pd.DataFrame: `stop_id`, the route_day columns, and `value_label`.
    """
    result = stop_pairs.merge(route_day, on=KEY)
    return result.assign(value_label=STOP_LABEL)
