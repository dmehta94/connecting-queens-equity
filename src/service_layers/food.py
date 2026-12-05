import geopandas as gpd
import numpy as np
import pandas as pd

from proximity import filter_to_stop_zone, ROOT

SNAP_RETAILERS = ROOT / "data" / "raw" / "usda_snap_retailers_2026.geojson"
FOOD_GROUP_TAGS = ROOT / "data" / "reference" / "usda_snap_food_group_tags_2026.csv"

# Food layer
PHARMACY_PATTERN = r"pharmacy|cvs|walgreen|rite aid|duane reade|farmacia|drug|chemist|\brx\b"
DOLLAR_STORE_PATTERN = r"dollar|99 ?cent"
CONVENIENCE_PATTERN = r"\bdeli\b|mini ?mar(?:t|ket)|convenience"
FULL_PLATE_TYPES = ("Supermarket", "Super Store", "Grocery Store")
CONTEXT_TYPES = ("Convenience Store", "Restaurant Meals Program")
TAGGED_TYPES = ("Specialty Store", "Other")
CONTEXT_NAME_PATTERN = "|".join([PHARMACY_PATTERN, DOLLAR_STORE_PATTERN, CONVENIENCE_PATTERN])
FOOD_COLUMNS = [
    "food_score", "food_score_uncapped", "food_store_count",
    "context_store_count"
]

TAG_SHARES = {
    "full_plate": 1,
    "produce": 0.5,
    "bread+protein": 0.5,
    "bread": 0.25,
    "protein": 0.25,
    "no_plate_food": 0,
    "sweets": 0,
    "unknown": 0,
} # Share of a Harvard Healthy Eating Plate: vegetables and fruit 1/2, whole grains 1/4, healthy protein 1/4

def load_candidate_snap_retailers(stops: gpd.GeoDataFrame, radius_m: float = 366) -> gpd.GeoDataFrame:
    """
    Read all NY SNAP retailers and keep those within radius_m (straight line) of
    any bus stop, using filter_to_stop_zone().

    Args:
        stops (gpd.GeoDataFrame): Deduplicated bus stops.
        radius_m (float): Radius of the buffer in meters (default: 366).

    Returns:
        gpd.GeoDataFrame: Candidate SNAP retailers within the union of the bus stop buffers, in EPSG:6538.
    """

    snap_gdf = gpd.read_file(SNAP_RETAILERS)
    candidate_snap_gdf = filter_to_stop_zone(snap_gdf, stops, radius_m=radius_m)

    return candidate_snap_gdf

def assign_food_shares(candidates: gpd.GeoDataFrame) -> gpd.GeoDataFrame:
    """
    Assign food shares to each candidate SNAP retailer that qualifies.

    Join the candidate SNAP retailers GeoDataFrame (EPSG:6538) with the
    reviewed tags in FOOD_GROUP_TAGS, add the layer ("scored", "context", or
    "none") and share (0 to 1, set only for scored retailers) to the
    GeoDataFrame.

    Args:
        candidates (gpd.GeoDataFrame): candidate SNAP retailers as loaded by 
        load_candidate_snap_retailers() in EPSG:6538
    
    Returns:
        gpd.GeoDataFrame: a copy of the original GeoDataFrame with two new columns (layer and share) appended to it and the Record_ID converted to a string in EPSG:6538
    """
    tags = pd.read_csv(FOOD_GROUP_TAGS, dtype={"Record_ID": str})
    candidates_with_shares = candidates.copy()
    candidates_with_shares["Record_ID"] = candidates_with_shares["Record_ID"].astype(str)
    candidates_with_shares = candidates_with_shares.merge(
        tags[["Record_ID", "proposed_tag"]], on="Record_ID", how="left"
    )

    store_type = candidates_with_shares["Store_Type"]
    tag = candidates_with_shares["proposed_tag"]
    name_matches = candidates_with_shares["Store_Name"].str.contains(CONTEXT_NAME_PATTERN, case=False, na=False)

    layer = np.select(
        [
            store_type.isin(FULL_PLATE_TYPES),
            store_type.isin(CONTEXT_TYPES),
            (store_type == "Other") & name_matches,
            store_type.isin(TAGGED_TYPES) & (tag == "context_convenience"),
            store_type.isin(TAGGED_TYPES) & tag.notna(),
            ], [
                "scored", "context", "context", "context", "scored"
            ],
            default="none"
    )

    candidates_with_shares["layer"] = layer
    candidates_with_shares["share"] = np.where(layer == "scored",
         np.where(store_type.isin(FULL_PLATE_TYPES), 1.0, tag.map(TAG_SHARES)),
         np.nan)
    candidates_with_shares = candidates_with_shares.drop(columns="proposed_tag")
    return candidates_with_shares

def score_food(destinations: pd.DataFrame, stop_ids: pd.Series) -> pd.DataFrame:
    """
    Score food access for each stop based on the reachable destinations.

    Count the number of scored retailers with a share above 0 and the context
    retailers, sum the scored retailers' shares, cap the summed score at 1.0,
    and fill missing stops with 0s.

    Args:
        destinations (pd.DataFrame): The columns from assign_food_shares() plus stop_id and walk_m for each reachable destination.
        stop_ids (pd.Series): The stop_id values for all stops, so that stops with no reachable destinations are included in the output.

    Returns:
        pd.DataFrame: One row per stop, with stop_id, food_score_uncapped
            (summed plate shares of scored stores), food_score (the same,
            capped at 1), food_store_count (scored stores with a share above
            0), and context_store_count.
    """

    scored = destinations[destinations["layer"] == "scored"]
    context = destinations[destinations["layer"] == "context"]

    scored_counts = scored.groupby("stop_id").agg(
        food_store_count=("share", lambda x: (x > 0).sum()),
        food_score_uncapped=("share", "sum")
    ).reset_index()

    context_counts = context.groupby("stop_id").agg(
        context_store_count=("share", "size")
    ).reset_index()

    scores = stop_ids.to_frame(name="stop_id").merge(
        scored_counts, on="stop_id", how="left"
    ).merge(
        context_counts, on="stop_id", how="left"
    ).fillna(0).astype({"food_store_count": int, "context_store_count": int})

    scores["food_score"] = scores["food_score_uncapped"].clip(upper=1.0)

    return scores