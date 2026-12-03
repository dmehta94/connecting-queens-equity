import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT / "src"))

from proximity import ( # noqa: E402
    load_queens_stops, load_pedestrian_graph, giant_component_nodes, snap_to_giant, walk_distances, score_food, NETWORK_FLAG_M
 )
from service_layers.food import ( # noqa: E402
    assign_food_shares, load_candidate_snap_retailers
 )

FOOD_PROXIMITY_OUT = ROOT / "data" / "derived" / "proximity_food_2026.csv"
FOOD_PROXIMITY_COLUMNS = ["stop_id", "food_score", "food_score_uncapped", "food_store_count", "context_store_count", "snap_m", "network_flag"]

def build_food_proximity(path: Path = FOOD_PROXIMITY_OUT) -> pd.DataFrame:
    """
    Run the whole food proximity pipeline from the raw files to the output CSV.

    Load the stops, load the candidate SNAP retailers, assign food shares to
    each candidate, load the pedestrian network graph, identify the nodes of
    the giant component, snap the stops and shared-out stores to those nodes,
    determine the walk distances for snapped stops, score food access, merge
    the stops' snap_m onto the scores, add the network_flag, order all seven
    columns, and write to the CSV at path with index=False, then return the
    table.

    Args:
        path (Path): Where to write the CSV. Default is FOOD_PROXIMITY_OUT.
    
    Returns:
        pd.DataFrame: One row per stop, with stop_id, food_score,
            food_score_uncapped, food_store_count, context_store_count,
            snap_m, and network_flag, in that order.
    """
    stops = load_queens_stops()
    candidates = load_candidate_snap_retailers(stops)
    candidates = assign_food_shares(candidates)
    G, nodes = load_pedestrian_graph()
    giant_nodes = giant_component_nodes(G, nodes)
    snapped_stops = snap_to_giant(stops, giant_nodes)
    snapped_stores = snap_to_giant(candidates, giant_nodes)
    reachable = walk_distances(G, snapped_stops)
    scores = score_food(reachable, snapped_stops, snapped_stores)
    merged = scores.merge(snapped_stops[["stop_id", "snap_m"]], on="stop_id", how="left")
    merged["network_flag"] = merged["snap_m"] > NETWORK_FLAG_M
    merged = merged[FOOD_PROXIMITY_COLUMNS]
    merged.to_csv(path, index=False)
    return merged

if __name__ == "__main__":
    build_food_proximity()