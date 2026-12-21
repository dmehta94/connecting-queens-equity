# Brooklyn bus feed check, 2026-12-21

No table, proximity file, map file, or code was changed. One raw file was downloaded, with approval.

## Answer

The nine unscored routes (Q14, Q24, Q29, Q39, Q54, Q55, Q56, Q59, Q67) are scheduled in MTA's Brooklyn bus feed. Their stops are not wrongly counted as having no service. The bigger problem is that 302 of their Queens stops are missing from the project altogether.

## The feed

| Item | Value |
| --- | --- |
| Source | https://rrgtfsfeeds.s3.amazonaws.com/gtfs_b.zip, linked from https://www.mta.info/developers |
| Saved as | `data/raw/mta_gtfs_b_2026.zip` (gitignored), 17,046,285 bytes, MD5 `00766c01563325dc282e6414ef49127b` |
| Posted | 2026-10-16 15:14:43 GMT (`Last-Modified` header; the page shows no date) |
| Expiry | 2027-01-02 (`feed_info.txt` and `calendar.txt`) |
| Start | `feed_info.txt` says Oct 12; `calendar.txt` starts Oct 8, which has 2 trips |
| Contents | 307 routes, 58,357 trips, 4,575 stops; 250 routes are not Q routes |
| Nine routes | All have trips: Q14 800, Q24 834, Q29 694, Q39 664, Q54 974, Q55 877, Q56 808, Q59 735, Q67 440 |
| Service IDs | 37, prefixed by depot (`EN`, `FB`, `FP`, `GA`, `JG`, `UP`), in `D6` (Weekday, Weekday-SDon, Saturday, Sunday) and `O6` (Weekday) forms |
| Nov 18 | 7 IDs, all `D6-Weekday-SDon` |
| Nov 15 | 7 IDs: the `D6-Sunday` set plus `JG_D6-Weekday-SDon-BM` |
| Jun 28 to Oct 7 gap | Not covered: 0 of 102 days have service |

The nine are the only Q routes with trips in this feed. They do not overlap the 113 routes in the saved feeds, and together they make 122.

## Stop counts

Midday local service, computed with `feed_departures()` from `scripts/service_snapshots.py` for Wed Nov 18 and Sun Nov 15.

| Measure | Weekday | Sunday |
| --- | --- | --- |
| No-service stops now, of 2,986 | 212 | 246 |
| of which express only | 156 | 156 |
| of which local route, none in the window | 54 | 88 |
| of which only non-project routes (BM5) | 2 | 2 |
| Served only by the nine routes | 0 | 0 |
| Gain service once the nine are loaded | 23 (Q14 15, Q55 6, Q54 2) | 23 (same) |
| New Queens stops, all with service | 302 | 302 |
| After: served of 3,288 | 3,099 | 3,065 |
| After: no service | 189 | 223 |

None of the no-service stops can belong only to the nine routes, because every stop in the saved feeds has trips there. The nine routes serve 394 Queens stops; 92 are already on the list and 302 are not.

Cross-check from `vehicle_positions` (Oct 12 to Dec 19): every stop the nine routes were seen approaching 20 or more times and that the saved feeds lack is in the Brooklyn feed's `stop_times.txt`.

## Which layers filter on service

- Food, library, and school proximity files: no service filter and no route filter. Every Queens stop in `stops.txt` is scored.
- `scripts/build_map_data.py`: the only filter. It applies the weekday and Sunday local service flags to all layers.
- The library layer's "weekend" is branch opening hours (Saturday or Sunday). The bus snapshot is Sunday only.

## What would change

| Output | Change |
| --- | --- |
| `service_snapshots_2026.csv` | 302 Queens stops added; 23 existing stops gain service; counts rise at shared stops |
| `proximity_food_2026.csv`, `proximity_libraries_2026.csv`, `proximity_schools_2026.csv` | 2,986 to 3,286 stops with the route filter in step 2, which also drops the two BM5-only stops (3,288 if they stay); some existing values may shift (see below) |
| `map/data/stops_queens.geojson`, version stamp in `map/index.html` | New stops, changed service flags and counts. The NTA and tract files should not change |
| `missing_service_route_day.csv` | The nine routes go from unscored (2,880 rows) to scored from Oct 9 |
| `missing_service_stop_day.csv` | New stops, plus nine-route rows at shared stops |
| BigQuery `stops`, `stop_routes` | Still April data with 113 routes |

## What a rebuild would involve

1. Add the Brooklyn zip to `FEEDS` in `scripts/service_snapshots.py` and `src/proximity.py`. `build_missing_service.py` imports the first.
2. Filter `load_queens_stops()` to stops used by the 122 routes. Without a filter, the Brooklyn `stops.txt` adds 127 more Queens stops that no project route serves (3,415 in total).
3. Decide on stop positions. Adding the feed moves 79 existing stops by more than 0.5 m (15 by more than 10 m, 33.1 m at most), because `load_queens_stops()` takes the midpoint of conflicting copies. Three more stops (503917, 504372, 505412) pass the 37 m warning.
4. Run `service_snapshots.py`, then `build_proximity.py`, `build_map_data.py`, and `build_missing_service.py`, and check the counts above.
5. Refresh BigQuery `stops` and `stop_routes` separately. `populate_stops.py` reads the April folders, and no April Brooklyn feed is saved.

Steps 1 to 3 are Medium risk. Publishing the map and writing BigQuery tables are High.

## Recommendation

Load the feed and rebuild before any number or map is presented. About 9% of Queens stops (302 of 3,288) are absent from the current proximity results and map. Do it before the feeds expire on Jan 2, 2027, or repeat this pull with the next quarter's feeds so that all of them cover the same dates.
