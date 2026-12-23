import warnings
import zipfile
from pathlib import Path

import geopandas as gpd
import numpy as np
import networkx as nx
import pandas as pd
import shapely
from collections import defaultdict

# Paths
ROOT = Path(__file__).parent.parent
FEEDS = {
    "q": ROOT / "data" / "raw" / "mta_gtfs_q_2026.zip",
    "busco": ROOT / "data" / "raw" / "mta_gtfs_busco_2026.zip",
    "b": ROOT / "data" / "raw" / "mta_gtfs_b_2026.zip"
}
BOROUGH_BOUNDARIES = ROOT / "data" / "raw" / "nyc_borough_boundaries_2024.geojson"
NETWORK_ZIP = ROOT / "data" / "raw" / "nycwalks_pedestrian_network_2026.zip"
NETWORK_LAYER = "NYC_pednetwork_estimates_counts_2018-2019.geojson"

# Walking and stop parameters
MAX_STOP_GAP_M = 37 # feeds' gap for one stop above which the midpoint could be >5% of the 366 m radius off.
WALK_RADIUS_M = 366
NETWORK_FLAG_M = 50

# Snapshot parameters
# Window matches the one in scripts/service_snapshots.py
# Any layer's hours table must spell days as below
MIDDAY_START = "10:00"
MIDDAY_END = "14:00"
SNAPSHOT_DAYS = {
    "weekday": ("Monday", "Tuesday", "Wednesday", "Thursday", "Friday"),
    "weekend": ("Saturday", "Sunday")
}

def flag_open_window(operating_hours: pd.DataFrame, start_time: str = MIDDAY_START, end_time: str = MIDDAY_END) -> pd.DataFrame:
    """
    Flag whether a place is open during the given time window.

    Add a true/false column `open_window` to the operating_hours table, which
    is True if the place is open during the time window. Operating hours
    touching the window are not considered open in the window (e.g.
    open_time="14:00" is not open during the window 10:00-14:00). A place that
    is closed or has unlisted operating hours registers as False.

    Args:
        operating_hours (pd.DataFrame): A table of operating hours with columns
            `day`, `status`, `open_time`, and `close_time`.
        start_time (str): The start of the time window, in HH:MM format.
        end_time (str): The end of the time window, in HH:MM format.

    Returns:
        pd.DataFrame: A copy of operating_hours with a new boolean column
            `open_window` that is True if the place is open during the time
            window.
    """
    
    hours = operating_hours.copy()
    hours["open_window"] = (
        (hours["status"] == "open") &
        (hours["open_time"] < end_time) &
        (hours["close_time"] > start_time)
    )
    return hours

def flag_open_snapshot(operating_hours: pd.DataFrame, identifier: str, snapshots: dict = SNAPSHOT_DAYS) -> pd.DataFrame:
    """
    Aggregate open_window data to reflect whether each place is open for
    at least one day in each snapshot.

    Creates a single row for each place, with a column for each snapshot, named
    open_<snapshot> (by default open_weekday and open_weekend), stating the
    aggregate of whether the place is open on at least one day of each snapshot.

    Args:
        operating_hours (pd.DataFrame): A table of operating hours with the
            column named by identifier, and the columns `day`, `status`,
            `open_time`, `close_time`, and `open_window` (the output of
            flag_open_window()).
        identifier (str): The name of the column that identifies each place
            (e.g. "branch" for libraries).
        snapshots (dict): A dictionary of snapshots, with the snapshot name as
            the key and a tuple of days in that snapshot as the value. Default
            is SNAPSHOT_DAYS. A place with no rows for any of a snapshot's days
            is assigned False for that snapshot.

    Returns:
        pd.DataFrame: An aggregated pivot table of operating_hours with one row
            per place and a column for each snapshot, named open_<snapshot>,
            stating whether the place is open on at least one day of that
            snapshot, with the identifier column first.
    """

    hours = operating_hours.copy()
    hours["open_window"] = hours["open_window"].fillna(False)
    pivot = hours.pivot_table(
        index=identifier, columns="day", values="open_window", aggfunc="any"
    ).reset_index()

    for day in snapshots.values():
        for d in day:
            if d not in pivot.columns:
                pivot[d] = False
                
    for snapshot, days in snapshots.items():
        pivot[f"open_{snapshot}"] = pivot[list(days)].any(axis=1)

    return pivot[[identifier, *[f"open_{s}" for s in snapshots.keys()]]]

def _read(zf: zipfile.ZipFile, name: str, **kwargs) -> pd.DataFrame:
    """
    Read one GTFS text file from an open zip as strings.

    Args:
        zf: Open GTFS zip file.
        name: File name inside the zip, such as "trips.txt".
        **kwargs: Passed through to pd.read_csv (for example usecols).

    Returns:
        pd.DataFrame: The file contents, all columns as strings.
    """

    with zf.open(name) as f:
        return pd.read_csv(f, dtype=str, encoding="utf-8-sig", **kwargs)

def load_queens_stops() -> gpd.GeoDataFrame:
    """
    Read stops from the GTFS stops.txt files, with stop_id as text,
    keep stops served by the Q/QM routes, take the stop_ids from the Brooklyn
    feed that the other feeds lack, stack the tables, drop exact copies of stops,
    make points and reproject to EPSG:6538, keep only those stops in Queens,
    and give conflicting stops their midpoint.

    Returns:
        gpd.GeoDataFrame: `stop_id`, `stop_name`, `geometry` (points, EPSG:6538)

    Warns:
        UserWarning: When any stop’s copies are more than MAX_STOP_GAP_M (37 m) apart. The warning names those stops.
    """

    stops_frames = []
    for feed, path in FEEDS.items():
        with zipfile.ZipFile(path) as zf:
            current_stops = _read(zf, "stops.txt",usecols=["stop_id", "stop_name", "stop_lat", "stop_lon"])
            current_trips = _read(zf, "trips.txt", usecols=["route_id", "trip_id"])
            current_stop_times = _read(zf, "stop_times.txt", usecols=["trip_id", "stop_id"])

            q_trips = current_trips[current_trips["route_id"].str.startswith("Q")]
            q_stop_times = current_stop_times[current_stop_times["trip_id"].isin(q_trips["trip_id"])]
            current_stops = current_stops[current_stops["stop_id"].isin(q_stop_times["stop_id"])]

            if feed == "b":
                check_stops = pd.concat(stops_frames)["stop_id"]
                current_stops = current_stops[~current_stops["stop_id"].isin(check_stops)]
            stops_frames.append(current_stops)

    stops_df = pd.concat(stops_frames, ignore_index=True).drop_duplicates(subset=["stop_id", "stop_lat", "stop_lon"])
    stops_gdf = gpd.GeoDataFrame(
        stops_df,
        geometry=gpd.points_from_xy(stops_df["stop_lon"], stops_df["stop_lat"]),
        crs="EPSG:4326",
    )
    stops_gdf = stops_gdf.to_crs("EPSG:6538")

    boroughs = gpd.read_file(BOROUGH_BOUNDARIES)
    queens = boroughs[boroughs["boroname"] == "Queens"]
    queens = queens.to_crs("EPSG:6538")

    queens_stops = stops_gdf[stops_gdf.within(queens.geometry.iloc[0])].copy()
    queens_stops["stop_x"] = queens_stops.geometry.x
    queens_stops["stop_y"] = queens_stops.geometry.y

    queens_mask = queens_stops.duplicated(subset=["stop_id"], keep=False)
    conflicts = queens_stops[queens_mask].copy()
    gap = conflicts.groupby("stop_id")[["stop_x", "stop_y"]].agg(lambda s: s.max() - s.min())
    gap["dist"] = (gap["stop_x"] ** 2 + gap["stop_y"] ** 2) ** 0.5

    midpoints = queens_stops.groupby("stop_id").agg(
        x = ("stop_x", "mean"), y = ("stop_y", "mean"), stop_name = ("stop_name", "first")
        ).reset_index()

    high_gap_stops = gap[gap["dist"] > MAX_STOP_GAP_M].index.tolist()
    if len(high_gap_stops) > 0:
        warnings.warn(f"{len(high_gap_stops)} stop_id(s) have multiple locations more than {MAX_STOP_GAP_M} m apart. Using midpoints.\n"
                      f"stop_id(s): {', '.join(high_gap_stops)}")

    stops_out = gpd.GeoDataFrame(
        midpoints[["stop_id", "stop_name"]],
        geometry=gpd.points_from_xy(midpoints["x"], midpoints["y"]),
        crs="EPSG:6538"
    )

    return stops_out

def filter_to_stop_zone(places: gpd.GeoDataFrame, stops: gpd.GeoDataFrame, radius_m: float = WALK_RADIUS_M) -> gpd.GeoDataFrame:
    """
    Converts both the places and stops to EPSG:6538, creates a buffer of the
    prescribed radius around each deduplicated bus stop, takes the union of
    those buffers, filters all places within that union, and returns the
    resulting GeoDataFrame of places within the union of the bus stop buffers.

    Args:
        places (gpd.GeoDataFrame): Places to filter.
        stops (gpd.GeoDataFrame): Deduplicated bus stops.
        radius_m (float): Radius of the buffer in meters (default: 366).

    Returns:
        gpd.GeoDataFrame: Places within the union of the bus stop buffers, in EPSG:6538.
    """

    places = places.to_crs("EPSG:6538")
    stops = stops.to_crs("EPSG:6538")
    inclusion_zone = stops.buffer(radius_m).union_all()
    filtered_places = places[places.within(inclusion_zone)].copy()

    return filtered_places

def load_pedestrian_graph() -> tuple[nx.Graph, gpd.GeoDataFrame]:
    """
    Load the NYC Walks pedestrian network as a graph for walking distances.

    Read the GeoJSON from the NYC Walks zip at NETWORK_ZIP (GUID and geometry
    only), ensure that the CRS is EPSG:6538 by converting if necessary, build
    the segment table, give each node an integer ID, drop self-loops, keep the
    shortest of each parallel pair, and build a network graph.

    Returns:
        nx.Graph: A graph of the network with edges (length in m, GUID)
        gpd.GeoDataFrame: A GeoDataFrame of the graph's nodes, indexed by
            node ID, point geometry in EPSG:6538
    """
    network = gpd.read_file(f"zip://{NETWORK_ZIP}!{NETWORK_LAYER}", columns=["__GUID"]).to_crs("EPSG:6538")

    starts = shapely.get_point(network.geometry.values, 0)
    ends = shapely.get_point(network.geometry.values, -1)

    segments = pd.DataFrame({
        "start_x": shapely.get_x(starts),
        "start_y": shapely.get_y(starts),
        "end_x": shapely.get_x(ends),
        "end_y": shapely.get_y(ends),
        "length": network.length.to_numpy(),
        "guid": network["__GUID"].to_numpy()
    })

    all_xs = np.concatenate([segments["start_x"], segments["end_x"]])
    all_ys = np.concatenate([segments["start_y"], segments["end_y"]])

    codes, uniques = pd.factorize(pd.MultiIndex.from_arrays([all_xs, all_ys]))

    n = len(segments)
    segments["u"] = codes[:n]
    segments["v"] = codes[n:]
    segments["lo"] = np.minimum(segments["u"], segments["v"])
    segments["hi"] = np.maximum(segments["u"], segments["v"])

    segments = segments[segments["u"] != segments["v"]].sort_values("length").drop_duplicates(subset=["lo", "hi"])

    G = nx.from_pandas_edgelist(segments, source="u", target="v", edge_attr=["length", "guid"])

    nodes = gpd.GeoDataFrame(
        geometry=gpd.points_from_xy(uniques.get_level_values(0), uniques.get_level_values(1)), crs="EPSG:6538"
    )

    return G, nodes

def giant_component_nodes(G: nx.Graph, nodes: gpd.GeoDataFrame) -> gpd.GeoDataFrame:
    """
    Filter all nodes of physical network down to only those in the giant
    connected component.

    Snapping uses these nodes so every stop and essential service location
    lands on the four-borough network.
    
    Ensure the nodes GDF is in EPSG:6538, then identify the largest connected
    component of G as a set of node IDs, and keep the rows of nodes whose
    index is in that set.
    
    Args:
        G (nx.Graph): the network graph of which we want the giant component
        nodes (gpd.GeoDataFrame): a GeoDataFrame of the nodes of G with index
            node_ID.
        
    Returns:
        gpd.GeoDataFrame: a reduced GeoDataFrame of those nodes which lie in
            the largest connected component.
    """

    nodes = nodes.to_crs("EPSG:6538")
    giant = max(nx.connected_components(G), key=len)
    giant_nodes = nodes[nodes.index.isin(giant)]
    return giant_nodes

def snap_to_giant(points: gpd.GeoDataFrame, giant_nodes: gpd.GeoDataFrame) -> gpd.GeoDataFrame:
    """
    Add two new columns to the points GeoDataFrame: node (the ID of the nearest
    giant-component node) and snap_m (the distance to it, in meters).

    Convert points to the CRS of giant_nodes, join each point to its nearest
    node, drop tie duplicates, keeping one row per the original index, and
    rename the joined node column to node.

    Args:
        points (gpd.GeoDataFrame): locations of interest
        giant_nodes (gpd.GeoDataFrame): the nodes of a network that lie in its
            largest connected component

    Returns:
        gpd.GeoDataFrame: a copy of points with the new node and snap_m columns
    """
    if giant_nodes.crs is None:
        raise ValueError("giant_nodes has no CRS; expected the output of giant_component_nodes().")
    snapped_points = points.to_crs(giant_nodes.crs)
    snapped_points = gpd.sjoin_nearest(snapped_points, giant_nodes[["geometry"]], how="left", distance_col="snap_m")
    snapped_points = snapped_points.rename(columns={"index_right": "node"})
    snapped_points = snapped_points[~snapped_points.index.duplicated(keep="first")]
    return snapped_points

def walk_distances(G: nx.Graph, snapped_stops: gpd.GeoDataFrame, radius_m: float = WALK_RADIUS_M) -> dict:
    """
    Determine which nodes of network G are walkable from each stop within the
    given radius in meters.

    Loop over all stops, determine the budget (radius_m - snap_m), store empty
    dictionaries for stops with a budget of 0 or less, run Dijkstra's algorithm
    on the rest with cutoff=budget, and store the result under the stop's
    stop_id. Return the dictionary of dictionaries for all stops.

    Args:
        G (nx.Graph): The pedestrian network with edge length in meters
        snapped_stops (gpd.GeoDataFrame): Stops from snap_to_giant() with
            stop_id, node, and snap_m columns.
        radius_m (float): The radius that determines the budget. Default is
            WALK_RADIUS_M.

    Returns:
        dict: {stop_id: {node: meters}}. Distances along the network from each
            stop's node and excluding the snap legs.
    """

    reachable = {}
    for stop_id, node, snap_m in zip(snapped_stops["stop_id"], snapped_stops["node"], snapped_stops["snap_m"]):
        budget = radius_m - snap_m
        if budget <= 0:
            reachable[stop_id] = {}
        else:
            reachable[stop_id] = nx.single_source_dijkstra_path_length(G, node, cutoff=budget, weight="length")
    return reachable

def _points_by_node(points: gpd.GeoDataFrame, columns: list[str]) -> dict:
    """
    Produces a dictionary associating each network node that has points snapped
    to it with those points’ values for the requested columns..
    
    Args:
        points (gpd.GeoDataFrame): Snapped points from snap_to_giant(), with a
            node column and every column named in columns.
        columns (list[str]): The columns to carry for each point, in the order
            they should appear in each tuple.
    
    Returns:
        dict: {node: [(value, ...), ...]}, one tuple per point snapped to that
            node. Values are in the order given by columns.
    """
    points_by_node = defaultdict(list)
    for node, *values in points[["node", *columns]].itertuples(index=False, name=None):
        points_by_node[node].append(tuple(values))
    return points_by_node

def reachable_destinations(
        reachable: dict, snapped_stops: gpd.GeoDataFrame,
        snapped_destinations: gpd.GeoDataFrame, destination_columns: list[str],
        radius_m: float = WALK_RADIUS_M
) -> pd.DataFrame:
    """
    Determine which destinations are reachable from each stop within the given
    radius in meters, and return a DataFrame of one row per stop-destination
    pair.

    Args:
        reachable (dict): Output of walk_distances(), {stop_id: {node: meters}}.
        snapped_stops (gpd.GeoDataFrame): Stops from snap_to_giant(), with
            stop_id and snap_m columns.
        snapped_destinations (gpd.GeoDataFrame): Destinations from snap_to_giant(), with columns node and snap_m and every column in destination_columns.
        destination_columns (list[str]): The columns to carry for each destination, in the order they should appear.
        radius_m (float): Walking radius in meters, including both snap legs. Default is WALK_RADIUS_M.

    Returns:
        pd.DataFrame: One row per stop-destination pair, with stop_id, walk_m: the walk distance from the stop to the destination, and the requested columns.
    """
    dest_groups = _points_by_node(snapped_destinations, ["snap_m", *destination_columns])
    rows = []
    for stop_id, snap_m in zip(snapped_stops["stop_id"], snapped_stops["snap_m"]):
        budget = radius_m - snap_m
        for node, dist in reachable[stop_id].items():
            for dest_snap, *dest_values in dest_groups.get(node, []):
                if dist + dest_snap > budget:
                    continue
                rows.append({"stop_id": stop_id, "walk_m": dist + dest_snap + snap_m, **dict(zip(destination_columns, dest_values))})

    return pd.DataFrame(
        rows, columns=["stop_id", "walk_m", *destination_columns]
    )