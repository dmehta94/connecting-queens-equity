import geopandas as gpd
import pandas as pd

from proximity import ROOT

CCD_SCHOOLS = ROOT / "data" / "raw" / "nces_ccd_schools_2025_26.csv"
GEOCODED_SCHOOLS = ROOT / "data" / "derived" / "queens_schools_geocoded_2026.csv"

GRADE_FLAGS = [f"G_{g}_OFFERED" for g in range(7, 13)]

CCD_COLUMNS = [
    "NCESSCH", "SCH_NAME", "LEA_NAME", "SCH_TYPE_TEXT", "CHARTER_TEXT",
    "SY_STATUS_TEXT", "GSHI", "LSTREET1", "LCITY", "LSTATE", "LZIP",
] + GRADE_FLAGS
KEEP_COLUMNS = [
    "ncessch", "school", "level", "geometry"
]
SCHOOL_COLUMNS = [
    "school_count_middle", "school_count_high", "school_count_both"
]

OPEN_STATUSES = ["Open", "New", "Changed Boundary/Agency"]

QUEENS_ZIP_PREFIXES = ["111", "113", "114", "116"]
QUEENS_110_ZIPS = ["11004", "11005"]
PS993 = "360013504818" # The only public school in Queens in a border ZIP
                            # (11001) that serves grades 7 or up.
ROSE_M_SINGER = "360009806544" # Learning center in a Rikers Island jail; its
                               # students don't travel there by public transit.

def load_candidate_schools() -> pd.DataFrame:
    """
    Load all open public schools in Queens that serve any of grades 7-12 to a
    DataFrame.

    Read in all CCD schools into a DataFrame, then filter for those public
    schools in Queens by ZIP Code which are open (having a status as in
    OPEN_STATUSES) and serve any of grades 7-12, including PS 993, which
    lies in ZIP 11001, shared with Nassau County. The Rose M. Singer Center,
    on Rikers Island, is excluded.

    Returns:
        pd.DataFrame: one row per school with columns CCD_COLUMNS
    """

    schools = pd.read_csv(CCD_SCHOOLS, usecols = CCD_COLUMNS, dtype=str)
    in_queens = ((schools["LZIP"].str[:3].isin(QUEENS_ZIP_PREFIXES)) | (schools["LZIP"].isin(QUEENS_110_ZIPS))) | (schools["NCESSCH"] == PS993)
    is_secondary = (schools[GRADE_FLAGS] == "Yes").any(axis=1)
    is_open = (schools["SY_STATUS_TEXT"].isin(OPEN_STATUSES))
    is_excluded = schools["NCESSCH"] == ROSE_M_SINGER
    candidate_schools = schools[in_queens & is_open & is_secondary & ~is_excluded]
    return candidate_schools

def load_schools() -> gpd.GeoDataFrame:
    """
    Load all open public schools in Queens that serve any of grades 7-12 with
    their street-side point and which level they serve (middle, high, or both).
    
    Read in the geocoded schools csv as a DataFrame, assign a geometry based
    on longitude and latituds to make it a GeoDataFrame, right merge with
    the output of load_candidate_schools() on "ncessch" = "NCESSCH", define a
    column indicating the level(s) served, reduce to KEEP_COLUMNS, and output
    the new merged GeoDataFrame. No school in the output serves neither level.

    Returns:
        gpd.GeoDataFrame: one row per school, in EPSG:4326, with columns
        "ncessch", "school", "level", and "geometry"
    """
    school_points = pd.read_csv(GEOCODED_SCHOOLS, dtype={"ncessch": str})
    school_points = gpd.GeoDataFrame(
        school_points, geometry=gpd.points_from_xy(
            school_points["lon"], school_points["lat"]
        ), crs="EPSG:4326"
    )
    schools = school_points.merge(
        load_candidate_schools(), left_on="ncessch",
        right_on="NCESSCH", how="right"
    )
    is_middle = (schools[GRADE_FLAGS[:2]] == "Yes").any(axis=1)
    is_high = (schools[GRADE_FLAGS[2:]] == "Yes").any(axis=1)

    schools.loc[(is_middle & is_high), "level"] = "both"
    schools.loc[(is_middle & ~is_high), "level"] = "middle"
    schools.loc[(~is_middle & is_high), "level"] = "high"
    schools.loc[(~is_middle & ~is_high), "level"] = "neither"

    missing_geoms = schools["geometry"].isna()
    assert not missing_geoms.any(), f"The following schools are missing a geometry: {schools[missing_geoms]['school'].tolist()}."
    neither_levels = schools["level"] == "neither"
    assert not neither_levels.any(), f"The following schools do not serve any of grades 7-12: {schools[neither_levels]['school'].tolist()}."
    schools = schools[KEEP_COLUMNS]

    return schools

def score_schools(destinations: pd.DataFrame, stop_ids: pd.Series) -> pd.DataFrame:
    """
    Score school access for each stop based on the number of reachable schools
    serving any of grades 7-12.

    Count the number of schools within walking distance of each stop by level
        (middle, high, both).

    Args:
        destinations (pd.DataFrame): The columns from
            proximity.reachable_destinations() for each stop.
        stop_ids (pd.Series): The stop_id values for all stops, so that stops
            with no reachable destinations are included in the output.

    Returns:
        pd.DataFrame: One row per stop with stop_id as a string, school_count_middle,
            school_count_high, and school_count_both as ints.
    """
    school_counts = pd.crosstab(
        destinations["stop_id"].astype(str), destinations["level"]
    ).reindex(
        columns=["middle", "high", "both"], fill_value=0
    ).reindex(
        index=stop_ids.astype(str), fill_value=0
    ).add_prefix(
        "school_count_"
    ).rename_axis(
        "stop_id"
    ).reset_index()
    school_counts[SCHOOL_COLUMNS] = school_counts[SCHOOL_COLUMNS].astype(int)
    return school_counts