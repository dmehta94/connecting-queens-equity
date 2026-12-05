import geopandas as gpd
import pandas as pd

from proximity import ROOT, flag_open_window, flag_open_snapshot

OP_HOURS = ROOT / "data" / "raw" / "qpl_branch_hours_2026.csv"
BRANCH_GEOM = ROOT / "data" / "derived" / "qpl_branches_geocoded_2026.csv"

TEMP_CLOSED = {
    "Astoria": "Renovation",
    "Baisley Park": "Renovation, reopening fall 2028",
    "Douglaston": "New building",
    "Hollis": "Renovation, reopening fall 2027",
    "Lefrak City": "Closed; only a mobile library on Fridays",
    "Rego Park": "New building; a mobile library on Thursdays",
    "Rochdale Village": "HVAC replacement, reopening winter 2026-2027",
}
LIBRARY_COLUMNS = [
    "library_count_weekday", "library_count_weekend"
]

def load_libraries() -> gpd.GeoDataFrame:
    """
    Load Queens Public Library branches that are open to the public with their
    street-side point, and whether they're open in the snapshot windows.

    Read each library branch's operating hours from qpl_branch_hours_2026.csv,
    drop the seven temporarily closed branches, flag whether each remaining
    branch is open in each snapshot's midday window, attach each branch's
    street-side point, and return the resulting GeoDataFrame.

    Returns:
        gpd.GeoDataFrame: one row per branch, in EPSG:4326, and columns branch,
            open_weekday, open_weekend, and geometry.
    """
    hours = pd.read_csv(OP_HOURS, dtype=str)
    available_branches = set(hours["branch"])
    for branch in set(TEMP_CLOSED):
        assert branch in available_branches, f"{branch} is not found in the file."
    hours = hours[~hours["branch"].isin(TEMP_CLOSED.keys())]
    hours = flag_open_window(hours)
    hours = flag_open_snapshot(hours, "branch")
    points = pd.read_csv(BRANCH_GEOM)
    points = gpd.GeoDataFrame(
        points, geometry=gpd.points_from_xy(
            points["lon"], points["lat"]
            ), crs="EPSG:4326"
        )
    libraries = points.merge(hours, on="branch", how="right")
    libraries = libraries[["branch", "open_weekday", "open_weekend", "geometry"]]
    missing_branches = libraries["geometry"].isna()
    assert not missing_branches.any(), f"The following branches are missing a geometry: {libraries[missing_branches]['branch'].tolist()}."
    return libraries

def score_libraries(destinations: pd.DataFrame, stop_ids: pd.Series) -> pd.DataFrame:
    """
    Score library access for each stop based on the reachable open branches.

    Count the number of reachable open libraries within walking distance of each
    stop in each snapshot and fill missing stops with 0s.

    Args:
        destinations (pd.DataFrame): The columns from
            proximity.reachable_destinations() for each reachable destination.
        stop_ids (pd.Series): The stop_id values for all stops, so that stops
            with no reachable destinations are included in the output.

    Returns:
        pd.DataFrame: One row per stop, with stop_id, library_count_weekday (the
            number of reachable open libraries on weekdays), and
            library_count_weekend (the number of reachable open libraries on
            weekends).
    """

    library_counts = destinations.groupby("stop_id").agg(
        library_count_weekday=pd.NamedAgg(
            column="open_weekday", aggfunc="sum"
        ),
        library_count_weekend=pd.NamedAgg(
            column="open_weekend", aggfunc="sum"
        )).reset_index()

    counts = stop_ids.to_frame(name="stop_id").merge(
        library_counts, on="stop_id", how="left"
        ).fillna(0).astype({
        "library_count_weekday": int, "library_count_weekend": int
        })
    return counts