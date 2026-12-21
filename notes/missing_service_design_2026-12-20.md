# Missing service: design proposal, revision 2 (approved for Stage 2)

At design time no repo code had been written. The numbers come from read-only BigQuery queries, the saved GTFS zips, and throwaway scripts outside the repo.

## One-week signal check (Nov 16 to 22, 2026)

One row is one route, direction, and 15-minute sweep where either count is above zero (104,311 rows, 113 routes). `d` is observed minus scheduled.

| `d` | -4 or less | -3 | -2 | -1 | 0 | +1 | +2 | +3 | +4 or more |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Share of rows (%) | 0.1 | 0.5 | 3.0 | 19.5 | 54.2 | 18.7 | 3.3 | 0.5 | 0.1 |

- Below zero 23.1%, zero 54.2%, above zero 22.7%. It does not sit above zero almost everywhere, so the measure will not be mostly zeros.
- Scheduled 306,483; observed 306,432. **Net over the week: 0.0%.**
- Shortfall (clipped per sweep): **9.4%** of scheduled. Surplus: **9.4%**.
- By route, shortfall runs from 5.8% (10th percentile) to 18.7% (90th), 28.5% at most.
- A route-direction that was short 15 minutes earlier is short again 35.4% of the time, against 23.1% overall.
- Clipping after summing each clock hour gives 6.9% instead of 9.4%.

**How to read this.** Equal shortfall and surplus is what timing noise alone would also produce, and clipping turns half of that noise into "missing". The route spread and the persistence suggest something real on top, but this check cannot separate the two. Treat 9.4% as a comparison between routes and times, not as the share of buses that never ran. It is not an upper or a lower bound.

**The terminal rule moves the number.** With no rule at all: shortfall 5.4%, surplus 20.0%.

**Correction to the first draft.** It compared 716 observed with 578 scheduled at weekday noon. The 716 included about 63 rows from nine routes that have no schedule in the saved feeds. On the 113 scheduled routes, with the rule below, it is 546 observed against 542 scheduled.

## Nine routes have no schedule

Q14, Q24, Q29, Q39, Q54, Q55, Q56, Q59, Q67 are listed in the Queens feed's `routes.txt` but have no trips in either saved feed, now or in April. They are probably in MTA's Brooklyn feed (`gtfs_b.zip`), which I have not downloaded or checked. Until a schedule is loaded, they are **unscored**. BigQuery `stop_routes` also has only 113 routes, so this affects the stop snapshots, proximity, and the map, not only this measure.

## 1. Definitions

**Moment:** one 15-minute sweep, per route. `t` is the median `collected_at` of that route's rows. If the route has no rows, `swept_at` plus half the sweep duration.

**Schedule, resolved per date:** service IDs come from `calendar.txt` plus `calendar_dates.txt` for each date. No ID is hard-coded (D6, O6, and S6 all occur). The previous date is checked too, for trips timed past 24:00.

**Unscored (blank, never zero):** a route or date with no full schedule.

- Oct 1 to 8. Oct 8 resolves to only 10 overnight trips in the Queens feed, so it is not a full day.
- Early Oct 9, before the last Oct 8 trip would have ended (about 04:50).
- Jan 3, 2027 onward, until a new feed is in.
- The nine routes above.

Oct 9 to 11 have a schedule in `calendar.txt`, although `feed_info.txt` starts Oct 12. This design follows the calendar.

**Scheduled buses:** trips that have left their first stop and have not reached their second-to-last stop at `t`, New York time.

**Observed buses:** distinct `vehicle_id` in the sweep with a `next_stop_ref` that is not a terminal. A stop counts as a terminal only if it is the first or last stop of some pattern **and never a middle stop of another** for that route and direction. (Changed from the first draft, which also dropped 10,285 buses at short-turn points that other trips pass through.)

**Vehicle-to-trip matching:** none. Counts are compared by route and direction.

**Per sweep:** `shortfall = max(0, scheduled - observed)` and `surplus = max(0, observed - scheduled)`. Each is summed separately. `missing_share = sum(shortfall) / sum(scheduled)`. Surplus never offsets shortfall.

**Failed fetches:** a route with no rows in a sweep with `fetch_errors > 0` is dropped for that sweep, as is a sweep with no log row.

## 2. Module

`src/missing_service.py` and `scripts/build_missing_service.py`, importing `active_service_ids()` from `scripts/service_snapshots.py`.

## 3. Output

Two CSVs in `data/derived/` (gitignored). Nothing goes to BigQuery or the map.

`missing_service_route_day.csv`: `date` (local calendar date), `day_type`, `time_band` (`all_day`, `midday`), `route_id`, `direction_id`, `status` (`scored`, `too_few`, `no_service`, `unscored`), `sweeps_expected`, `sweeps_used`, `scheduled`, `observed`, `shortfall`, `surplus`, `missing_share`, `surplus_share`.

`missing_service_stop_day.csv`: `stop_id`, the same columns, and `value_label` = **"route-level value shown at this stop"**. Nothing stop-specific is measured.

`no_service`: nothing scheduled in the band. `too_few`: 1 to 19 scheduled sightings in the band (the threshold is a proposal).

## 4. Limitations

Draft line for the Limitations item (#24). It is a draft for you to rewrite; I did not edit the README or any issue.

> Missing service is measured by route and direction, so a value shown at a stop is the route's value, not something observed at that stop. Buses waiting at or near terminals can be counted as in service and hide real gaps, and timing noise between 15-minute sweeps can look like a gap.

The measure also cannot say why a bus is missing, tell a siting problem from a network problem (it takes the schedule as given), measure rider wait or bunching, or say whether a particular trip ran.

## 5. Main ways it could be wrong

| Problem | Effect |
| --- | --- |
| Timing noise, clipped per sweep | Overstates shortfall |
| Waiting, early, or layover buses counted as in service | Hides shortfall in the same sweep |
| Slow traffic stretches trips, so more buses are on the road | Hides shortfall |
| A running bus is not tracked | Overstates shortfall |
| Schedule changed after the Oct 16 feed, or a detour | Either |
| Infrequent route | At one scheduled bus, noise is large |

## Stage 2 plan (Medium risk, read-only on BigQuery)

| Step | Check |
| --- | --- |
| Scheduled counts | Tests: after midnight, calendar exception, unscored date and route, terminal rule, DST on Nov 1 |
| Observed counts, clipping | Tests: duplicate vehicle, short-turn stop, null stop, fetch error, surplus not offsetting shortfall |
| Script and output | Row counts; unscored rows are blank |
| Reproduce this week | 9.4% shortfall and 9.4% surplus, or explain the difference |
| Spot checks | Q43, Q46, Q36, one sweep each, by hand |
