import sys
from pathlib import Path

import geopandas as gpd
import pandas as pd

ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT / "src"))

from proximity import ( # noqa: E402
    load_queens_stops, load_pedestrian_graph, giant_component_nodes, snap_to_giant, walk_distances, reachable_destinations, NETWORK_FLAG_M
)
from service_layers.food import ( # noqa: E402
    load_candidate_snap_retailers, assign_food_shares, score_food, FOOD_COLUMNS
)
from service_layers.libraries import ( # noqa: E402
    load_libraries, score_libraries, LIBRARY_COLUMNS
)
from service_layers.schools import ( # noqa: E402
    load_schools, score_schools, SCHOOL_COLUMNS
)

FOOD_PROXIMITY_OUT = ROOT / "data" / "derived" / "proximity_food_2026.csv"
LIBRARY_PROXIMITY_OUT = ROOT / "data" / "derived" / "proximity_libraries_2026.csv"
SCHOOLS_PROXIMITY_OUT = ROOT / "data" / "derived" / "proximity_schools_2026.csv"

def walk_distance_from_stops() -> tuple[gpd.GeoDataFrame, gpd.GeoDataFrame, gpd.GeoDataFrame, dict]:
    """
    Compute walk distances from each stop along the pedestrian network.

    Load the stops, load the pedestrian network graph, identify the nodes of
    the giant component, snap the stops to those nodes, and determine the walk
    distances for snapped stops.

    Returns:
        tuple[gpd.GeoDataFrame, gpd.GeoDataFrame, gpd.GeoDataFrame, dict]: 
            The stops, the giant component nodes, the snapped stops, and the walk distances along the network from each stop's node and excluding the snap legs.
    """
    stops = load_queens_stops()
    G, nodes = load_pedestrian_graph()
    giant_nodes = giant_component_nodes(G, nodes)
    snapped_stops = snap_to_giant(stops, giant_nodes)
    reachable = walk_distances(G, snapped_stops)
    return (stops, giant_nodes, snapped_stops, reachable)

def write_proximity_output(scores: pd.DataFrame, snapped_stops: gpd.GeoDataFrame, layer_columns: list[str], path: Path) -> pd.DataFrame:
    """
    Write the scored and ordered proximity layer to a CSV file with the snap_m
    and network_flag columns added.
    
    Merge each stop's snap_m to a scored proximity layer, add a network_flag
    column based on the snap_m, order the columns according to layer_columns,
    write to the CSV at path with index=False, and return the merged DataFrame.

    Args:
        scores (pd.DataFrame): The scored proximity layer with stop_id and
            score columns.
        snapped_stops (gpd.GeoDataFrame): The snapped stops with stop_id and
            snap_m columns.
        layer_columns (list[str]): The list of the layer's own score columns to
            include in the output CSV.
        path (Path): The path to write the CSV file to.
        
    Returns:
        pd.DataFrame: The merged DataFrame with columns stop_id, layer_columns, snap_m, and network_flag.
    """
    merged = scores.merge(snapped_stops[["stop_id", "snap_m"]], on="stop_id", how="left")
    merged["network_flag"] = merged["snap_m"] > NETWORK_FLAG_M
    ordered_columns = ["stop_id"] + layer_columns + ["snap_m", "network_flag"]
    merged = merged[ordered_columns]
    merged.to_csv(path, index=False)
    return merged

def build_food_proximity(stops: gpd.GeoDataFrame, giant_nodes: gpd.GeoDataFrame, snapped_stops: gpd.GeoDataFrame, reachable: dict, path: Path = FOOD_PROXIMITY_OUT) -> pd.DataFrame:
    """
    Build the food proximity layer and write it to a CSV file.

    Load the candidate SNAP retailers, assign food shares to them, snap them to
    the giant component nodes, determine the reachable destinations for each
    stop, score the food access for each stop, and write the scored food layer
    to a CSV file.

    Args:
        stops (gpd.GeoDataFrame): The stops with stop_id and geometry columns.
        giant_nodes (gpd.GeoDataFrame): The giant component nodes.
        snapped_stops (gpd.GeoDataFrame): The snapped stops with stop_id,
            node, snap_m, and geometry columns.
        reachable (dict): The walk distances along the network from each stop's
            node and excluding the snap legs.
        path (Path): The path to write the scored proximity layer CSV file to.

    Returns:
        pd.DataFrame: The scored proximity layer with columns stop_id,
            food_score, food_score_uncapped, food_store_count,
            context_store_count, snap_m, and network_flag.
    """
    candidates = load_candidate_snap_retailers(stops)
    candidates = assign_food_shares(candidates)
    snapped_stores = snap_to_giant(candidates, giant_nodes)
    destinations = reachable_destinations(reachable, snapped_stops, snapped_stores, ["layer", "share"])
    scores = score_food(destinations, snapped_stops["stop_id"])
    return write_proximity_output(
        scores, snapped_stops, FOOD_COLUMNS, path
    )

def build_library_proximity(giant_nodes: gpd.GeoDataFrame, snapped_stops: gpd.GeoDataFrame, reachable: dict, path: Path = LIBRARY_PROXIMITY_OUT) -> pd.DataFrame:
    """
    Build the library proximity layer and write it to a CSV file.

    Load the library branches, snap them to the giant component nodes,
    determine which are reachable from a bus stop, score library access for
    each stop, and write the scored library layer to a CSV file.
    
    Args:
        giant_nodes (gpd.GeoDataFrame): The giant component nodes.
        snapped_stops (gpd.GeoDataFrame): The snapped stops with stop_id,
            node, snap_m, and geometry columns.
        reachable (dict): The walk distances along the network from each stop's
            node and excluding the snap legs.
        path (Path): The path to write the scored proximity layer CSV file to.
    
    Returns:
        pd.DataFrame: The scored library proximity layer with columns
            stop_id, library_count_weekday, library_count_weekend,
            snap_m, and network_flag.
    """
    branches = load_libraries()
    snapped_branches = snap_to_giant(branches, giant_nodes)
    destinations = reachable_destinations(reachable, snapped_stops, snapped_branches, ["open_weekday", "open_weekend"])
    scores = score_libraries(destinations, snapped_stops["stop_id"])
    return write_proximity_output(
        scores, snapped_stops, LIBRARY_COLUMNS, path
    )

def build_schools_proximity(giant_nodes: gpd.GeoDataFrame, snapped_stops: gpd.GeoDataFrame, reachable: dict, path: Path = SCHOOLS_PROXIMITY_OUT) -> pd.DataFrame:
    """
    Build the school proximity layer and write it to a CSV file.

    Load the schools, snap them to the giant component nodes,
    determine which are reachable from a bus stop, score school access for
    each stop, and write the scored school layer to a CSV file.
    
    Args:
        giant_nodes (gpd.GeoDataFrame): The giant component nodes.
        snapped_stops (gpd.GeoDataFrame): The snapped stops with stop_id,
            node, snap_m, and geometry columns.
        reachable (dict): The walk distances along the network from each stop's
            node and excluding the snap legs.
        path (Path): The path to write the scored proximity layer CSV file to.
    
    Returns:
        pd.DataFrame: The scored school proximity layer with columns stop_id, school_count_middle, school_count_high,
            school_count_both, snap_m, and network_flag.
    """
    schools = load_schools()
    snapped_schools = snap_to_giant(schools, giant_nodes)
    destinations = reachable_destinations(reachable, snapped_stops, snapped_schools, ["level"])
    scores = score_schools(destinations, snapped_stops["stop_id"])
    return write_proximity_output(
        scores, snapped_stops, SCHOOL_COLUMNS, path
    )

if __name__ == "__main__":
    stops, giant_nodes, snapped_stops, reachable = walk_distance_from_stops()
    build_food_proximity(stops, giant_nodes, snapped_stops, reachable)
    build_library_proximity(giant_nodes, snapped_stops, reachable)
    build_schools_proximity(giant_nodes, snapped_stops, reachable)