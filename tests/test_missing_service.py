"""
Unit tests for src/missing_service.py, on small hand-built frames.
"""
from datetime import date

import pandas as pd

import missing_service as ms

ROUTE_DIRS = pd.DataFrame({"route_id": ["Q1"], "direction_id": ["0"]})


def utc(text):
    """A New York clock time as a UTC timestamp."""
    return pd.Timestamp(text).tz_localize(ms.TZ).tz_convert("UTC")


def make_trips(*patterns):
    """Trips and stop times from (trip_id, service_id, [(stop, seconds)])."""
    trips, stop_times = [], []
    for trip_id, service_id, stops in patterns:
        trips.append({"trip_id": trip_id, "route_id": "Q1",
                      "direction_id": "0", "service_id": service_id})
        for sequence, (stop_id, seconds) in enumerate(stops, start=1):
            stop_times.append({"trip_id": trip_id, "stop_id": stop_id,
                               "stop_sequence": sequence,
                               "arrival": seconds, "departure": seconds})
    return pd.DataFrame(trips), pd.DataFrame(stop_times)


def make_vehicles(*rows):
    """Vehicle rows from (vehicle_id, next_stop_id, New York time)."""
    return pd.DataFrame([
        {"route_id": "Q1", "direction_id": "0", "vehicle_id": v,
         "next_stop_id": s, "collected_at": utc(t)} for v, s, t in rows])


def make_log(text, fetch_errors=0):
    return pd.DataFrame({"swept_at": [utc(text)], "duration_seconds": [60.0],
                         "fetch_errors": [fetch_errors]})


def test_a_trip_counts_until_its_second_to_last_stop():
    trips, stop_times = make_trips(
        ("t1", "D", [("a", 36000), ("b", 36600), ("c", 37200)]))
    spans = ms.trip_spans(stop_times, trips)
    scheduled, _ = ms.day_schedule(spans, date(2026, 11, 18), {"D"}, {"D"})
    moments = pd.DataFrame({
        "route_id": "Q1", "direction_id": "0",
        "t": [utc("2026-11-18 09:59"), utc("2026-11-18 10:05"),
              utc("2026-11-18 10:11")]})

    assert list(ms.count_scheduled(moments, scheduled)) == [0, 1, 0]


def test_trips_past_midnight_come_from_the_previous_service_date():
    trips, stop_times = make_trips(
        ("late", "TUE", [("a", 86400), ("b", 90000), ("c", 93600)]))
    spans = ms.trip_spans(stop_times, trips)
    scheduled, _ = ms.day_schedule(spans, date(2026, 11, 18), {"WED"}, {"TUE"})
    moments = pd.DataFrame({"route_id": ["Q1"], "direction_id": ["0"],
                            "t": [utc("2026-11-18 00:30")]})

    assert list(ms.count_scheduled(moments, scheduled)) == [1]


def test_service_day_follows_the_clock_change():
    # Clocks fall back on Nov 1, 2026. A 10:00 trip still leaves at 10:00.
    start = ms.service_start(date(2026, 11, 1))

    assert start + pd.Timedelta(hours=10) == utc("2026-11-01 10:00")
    assert ms.sweeps_in_band(date(2026, 11, 1), (0, 24)) == 100


def test_a_date_with_only_overnight_service_is_not_scheduled():
    trips, stop_times = make_trips(
        ("t1", "D", [("a", 0), ("b", 600), ("c", 1200)]))
    spans = ms.trip_spans(stop_times, trips)

    assert ms.day_schedule(spans, date(2026, 10, 8), {"D-BM"}, set()) is None
    assert ms.day_schedule(spans, date(2027, 1, 3), set(), {"D"}) is None


def test_early_hours_are_unscored_after_an_unscheduled_date():
    trips, stop_times = make_trips(
        ("t1", "D", [("a", 86400), ("b", 90000), ("c", 103800)]))
    spans = ms.trip_spans(stop_times, trips)

    _, scored_from = ms.day_schedule(spans, date(2026, 10, 9), {"D"}, set())

    assert scored_from == utc("2026-10-09 04:50")


def test_a_short_turn_stop_is_not_a_terminal():
    trips, stop_times = make_trips(
        ("full", "D", [("a", 0), ("b", 1), ("c", 2), ("d", 3)]),
        ("short", "D", [("b", 0), ("c", 1)]))

    terminals = ms.terminal_stops(stop_times, trips)

    assert terminals == {("Q1", "0", "a"), ("Q1", "0", "d")}


def test_observed_skips_duplicates_terminals_and_missing_stops():
    vehicles = make_vehicles(
        ("v1", "b", "2026-11-18 10:00:05"),
        ("v1", "b", "2026-11-18 10:00:06"),
        ("v2", "a", "2026-11-18 10:00:07"),
        ("v3", None, "2026-11-18 10:00:08"))

    observed = ms.count_observed(vehicles, {("Q1", "0", "a")})

    assert list(observed["observed"]) == [1]


def test_a_route_with_no_rows_is_unknown_only_if_a_fetch_failed():
    empty = make_vehicles(("v1", "b", "2026-11-18 10:00")).iloc[0:0]
    empty["collected_at"] = pd.to_datetime(empty["collected_at"], utc=True)

    failed = ms.build_moments(make_log("2026-11-18 10:00", 1), empty, ROUTE_DIRS)
    clean = ms.build_moments(make_log("2026-11-18 10:00", 0), empty, ROUTE_DIRS)

    assert len(failed) == 0
    assert list(clean["t"]) == [utc("2026-11-18 10:00:30")]


def test_surplus_does_not_offset_shortfall():
    times = [utc("2026-11-18 10:05"), utc("2026-11-18 10:20")]
    trips = pd.DataFrame({
        "route_id": "Q1", "direction_id": "0",
        "start_at": [utc("2026-11-18 10:00")] * 2,
        "penult_at": [utc("2026-11-18 11:00")] * 2})
    moments = pd.DataFrame({
        "sweep": [t.floor("15min") for t in times],
        "route_id": "Q1", "direction_id": "0", "t": times})
    observed = moments.assign(observed=[0, 4])[
        ["sweep", "route_id", "direction_id", "observed"]]

    sweeps = ms.score_sweeps(moments, trips, observed)

    assert list(sweeps["shortfall"]) == [2, 0]
    assert list(sweeps["surplus"]) == [0, 2]


def make_sweeps(scheduled, shortfall):
    return pd.DataFrame({
        "route_id": "Q1", "direction_id": "0",
        "t": [utc("2026-11-18 11:00")], "scheduled": [scheduled],
        "observed": [scheduled - shortfall], "shortfall": [shortfall],
        "surplus": [0]})


def test_shares_are_blank_unless_scored():
    day = date(2026, 11, 18)
    scored = ms.summarize_day(make_sweeps(20, 5), ROUTE_DIRS, day)
    few = ms.summarize_day(make_sweeps(19, 5), ROUTE_DIRS, day)
    unscored = ms.summarize_day(make_sweeps(20, 5).iloc[0:0], ROUTE_DIRS, day)

    assert list(scored["status"]) == ["scored", "scored"]
    assert list(scored["missing_share"]) == [0.25, 0.25]
    assert set(few["status"]) == {"too_few"}
    assert few["missing_share"].isna().all()
    assert set(unscored["status"]) == {"unscored"}
    assert unscored[["scheduled", "observed", "missing_share"]].isna().all().all()


def test_nothing_scheduled_is_no_service_not_too_few():
    result = ms.summarize_day(make_sweeps(0, 0), ROUTE_DIRS, date(2026, 11, 18))

    assert set(result["status"]) == {"no_service"}
    assert list(result["scheduled"]) == [0, 0]
    assert result["missing_share"].isna().all()


def test_stop_rows_are_labeled_route_level():
    route_day = ms.summarize_day(make_sweeps(20, 5), ROUTE_DIRS, date(2026, 11, 18))
    pairs = pd.DataFrame({"stop_id": ["a", "b"], "route_id": "Q1",
                          "direction_id": "0"})

    stops = ms.stop_lookup(route_day, pairs)

    assert len(stops) == 4
    assert set(stops["value_label"]) == {"route-level value shown at this stop"}
