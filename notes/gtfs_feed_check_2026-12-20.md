# GTFS feed check, 2026-12-20

Read-only check. No feed was downloaded, and no table, proximity layer, or map data was changed.

## Posted feeds

Source: https://www.mta.info/developers (the page shows no posted or effective dates, so the dates below are the `Last-Modified` headers of the zips).

| Feed | URL | Posted | Compared with the saved copy |
| --- | --- | --- | --- |
| NYCT Queens bus | https://rrgtfsfeeds.s3.amazonaws.com/gtfs_q.zip | 2026-10-16 15:14:43 GMT | Same size (5,983,145 bytes) and MD5/ETag as `data/raw/mta_gtfs_q_2026.zip` |
| MTA Bus Co | https://rrgtfsfeeds.s3.amazonaws.com/gtfs_busco.zip | 2026-10-16 15:14:45 GMT | Same size (8,446,523 bytes) and MD5/ETag as `data/raw/mta_gtfs_busco_2026.zip` |

The posted feeds are newer than April 2026, and they were already pulled on Nov 13. The April folders (`gtfs_q/`, `gtfs_busco/`) ended in June. The saved feeds are valid through 2027-01-02. MTA says the files hold only the current quarterly schedule, so check again around then.

## April folders against the current zips

- Stops served by the 122 Queens routes, citywide: 3,250 to 3,263 (38 added, 25 removed).
- Moved: 14 stops by more than 1 m, 10 by more than 10 m, 2 by more than 50 m (904299 Main St/39 Av, 122 m; 700514 Jackson Av/49 Av, 63 m).
- Queens routes: 122 in both, none added or removed. Outside that set, the MTA Bus Co or Queens zip gained B116 and 12 `T` shuttle routes.
- April service IDs: `B6`. `calendar.txt` runs 2026-04-11 to 2026-06-27.
- Current service IDs: `D6`, plus `O6` in the Queens zip and `S6` in MTA Bus Co. `calendar.txt` runs 2026-10-08 to 2027-01-02.
- 2026-11-18 resolves to `D6` only. 2026-11-15 also resolves to `D6` only.

### The Jun 28 to Oct 11 gap

Not covered. The current feeds have no active service before Oct 8. `feed_info.txt` gives a start date of Oct 12, but `calendar.txt` has active service from Oct 8 (Queens) and Oct 9 (MTA Bus Co). This differs from the CLAUDE.md statement that no saved GTFS covers Oct 1 to 11.

## Queens stop counts

| Source | Queens stops |
| --- | --- |
| BigQuery `stops` (matches the April folders exactly) | 2,973 |
| Current feeds, stops served by the 122 routes (`service_snapshots_2026.csv`) | 2,984 |
| Current feeds, every stop in `stops.txt` (`load_queens_stops()`, proximity CSVs) | 2,986 |

- 2,973 + 30 added - 19 removed = 2,984.
- The other 2 are 308086 (Linden Blvd/78 St) and 503792 (Linden Blvd/79 St). Only BM5 serves them. `load_queens_stops()` reads all of `stops.txt` with no route filter, while the snapshot script keeps only the 122 Q routes. 503792 is drop-off only.
- The proximity CSVs therefore score two stops that are not served by any project route. The map treats them as not served.

Added in Queens (30): 500385, 500415, 501278, 502433, 505398, 505502, 505545, 505548, 505551, 505559, 551009, 551138, 551451, 551456, 551457, 551462, 551463, 551476, 551790, 551921, 553224, 700926, 701030, 701047, 904417, 904418, 904419, 982509, 982510, 985123.

Removed in Queens (19): 500554, 503334, 505199, 505323, 505443, 550978, 551012, 552671, 553292, 700925, 701028, 701077, 701084, 804059, 904109, 904987, 982094, 982462, 982499.

## Express-route rule

`is_express()` in `scripts/service_snapshots.py` matches the `QM` prefix.

- Among the 122 Queens routes, the rule misses nothing: no non-QM route has express color `00933C` or "Express" in its name or description, and every QM route has the express color.
- `BM5` (express, no `QM` prefix) has 10 stops inside Queens in the MTA Bus Co feed. The rule never sees it, because the script's `^Q` route filter drops it first. If the route set ever grows past `Q` routes, the prefix rule would count BM5 as local.
- Q92 also carries the express color. It is a 7 line shuttle and is already excluded.
- Only the Queens and MTA Bus Co zips were checked.

## What would need rebuilding

The posted feeds are unchanged, so the snapshots, proximity CSVs, and map data need nothing from this check.

BigQuery `stops` and `stop_routes` still hold the April feeds. Refreshing them is a separate High-risk change: `scripts/populate_stops.py` reads the April folders and overwrites both tables. `routes` has the same 122 route IDs.

When a new quarterly feed changes a stop or service ID, rebuild in this order: `service_snapshots.py` (and its default dates), `build_proximity.py`, `build_map_data.py`, then `stops` and `stop_routes`.
