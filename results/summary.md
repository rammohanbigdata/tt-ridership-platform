# Results

## (a) October billable boardings vs closed invoice

| client_code | service_month | invoiced_boardings | known_at_close | current_boardings | late_boardings | late_amount_usd |
|---|---|---|---|---|---|---|
| CCT | 2026-10 | 2546 | 2546 | 2571 | 25 | 46.25 |
| HHS | 2026-10 | 8365 | 8365 | 8415 | 50 | 92.50 |
| RVU | 2026-10 | 21494 | 21494 | 21550 | 56 | 103.60 |

<details><summary>SQL</summary>

```sql
-- invoiced_boardings : what Finance billed on Nov 3 (frozen, finance.billing_monthly_closed)
-- known_at_close     : our count using only data that had arrived by the close date
-- current_boardings  : our count today, including data that arrived after the close
WITH stop_events AS (
  SELECT client_code, boardings, first_arrival_date, date_format(service_date, 'yyyy-MM') AS service_month
  FROM (SELECT client_code, boardings, first_arrival_date, service_date FROM cleansed_dev_ridership.shuttleops_stop_event
    UNION ALL SELECT client_code, boardings, first_arrival_date, service_date FROM cleansed_dev_ridership.ridelink_stop_event) AS combined_stop_events
)
SELECT closed.client_code,
       closed.service_month,
       closed.billed_boardings                                                              AS invoiced_boardings,
       SUM(CASE WHEN events.first_arrival_date <= closed.closed_on THEN events.boardings END) AS known_at_close,
       SUM(events.boardings)                                                                 AS current_boardings,
       SUM(events.boardings) - closed.billed_boardings                                       AS late_boardings,
       CAST((SUM(events.boardings) - closed.billed_boardings) * closed.rate_per_boarding AS DECIMAL(12,2))
                                                                                             AS late_amount_usd
FROM curated_dev_finance.billing_monthly_closed closed
JOIN stop_events events
  ON events.client_code = closed.client_code AND events.service_month = closed.service_month
WHERE closed.service_month = '2026-10'
GROUP BY closed.client_code, closed.service_month, closed.billed_boardings, closed.closed_on,
         closed.rate_per_boarding
ORDER BY closed.client_code
```

</details>

## (b) Top 3 route-hours by peak occupancy %, last complete week

| rank | client_code | route_id | route_name | service_date | local_hour | peak_occupancy_pct | peak_load | boardings |
|---|---|---|---|---|---|---|---|---|
| 1 | RVU | R1 | Campus Loop | 2026-11-07 | 8 | 237.5 | 57 | 332 |
| 2 | RVU | R1 | Campus Loop | 2026-11-04 | 8 | 212.5 | 51 | 275 |
| 2 | RVU | R1 | Campus Loop | 2026-11-06 | 12 | 212.5 | 51 | 355 |

<details><summary>SQL</summary>

```sql
-- Route-hour = one route, one service date, one local hour. Ties share a rank.
-- Occupancy % = passengers on board / (seated + standing) capacity on that date.
WITH last_complete_week AS (
  SELECT CASE WHEN dayofweek(MAX(service_date)) = 1                 -- data ends on a Sunday
              THEN to_date(date_trunc('week', MAX(service_date)))
              ELSE date_sub(to_date(date_trunc('week', MAX(service_date))), 7) END AS week_start
  FROM curated_dev_operations.ops_route_stop_hour
), route_hours AS (
  SELECT ops.client_code, ops.route_id, ops.route_name, ops.service_date, ops.local_hour,
         MAX(ops.peak_occupancy_pct) AS peak_occupancy_pct,
         MAX(ops.peak_load)          AS peak_load,
         SUM(ops.boardings)          AS boardings
  FROM curated_dev_operations.ops_route_stop_hour ops CROSS JOIN last_complete_week week
  WHERE ops.service_date BETWEEN week.week_start AND date_add(week.week_start, 6)
    AND ops.hour_known AND ops.peak_occupancy_pct IS NOT NULL
  GROUP BY ops.client_code, ops.route_id, ops.route_name, ops.service_date, ops.local_hour
)
SELECT * FROM (SELECT RANK() OVER (ORDER BY peak_occupancy_pct DESC) AS rank, * FROM route_hours)
WHERE rank <= 3
ORDER BY rank, service_date, local_hour
```

</details>

## (b, alternative reading) Top 3 route x hour-of-day, same week, across all days

| rank | client_code | route_id | route_name | local_hour | peak_occupancy_pct | avg_occupancy_pct | over_capacity_visits |
|---|---|---|---|---|---|---|---|
| 1 | RVU | R1 | Campus Loop | 8 | 237.5 | 73.6 | 61 |
| 2 | RVU | R1 | Campus Loop | 12 | 212.5 | 69.4 | 54 |
| 3 | RVU | R1 | Campus Loop | 7 | 129.17 | 47.7 | 11 |

<details><summary>SQL</summary>

```sql
WITH last_complete_week AS (
  SELECT CASE WHEN dayofweek(MAX(service_date)) = 1
              THEN to_date(date_trunc('week', MAX(service_date)))
              ELSE date_sub(to_date(date_trunc('week', MAX(service_date))), 7) END AS week_start
  FROM curated_dev_operations.ops_route_stop_hour
), route_hours_of_day AS (
  SELECT ops.client_code, ops.route_id, ops.route_name, ops.local_hour,
         MAX(ops.peak_occupancy_pct)          AS peak_occupancy_pct,
         ROUND(AVG(ops.avg_occupancy_pct), 1) AS avg_occupancy_pct,
         SUM(ops.over_capacity_visits)        AS over_capacity_visits
  FROM curated_dev_operations.ops_route_stop_hour ops CROSS JOIN last_complete_week week
  WHERE ops.service_date BETWEEN week.week_start AND date_add(week.week_start, 6)
    AND ops.hour_known AND ops.peak_occupancy_pct IS NOT NULL
  GROUP BY ops.client_code, ops.route_id, ops.route_name, ops.local_hour
)
SELECT * FROM (SELECT RANK() OVER (ORDER BY peak_occupancy_pct DESC) AS rank, * FROM route_hours_of_day)
WHERE rank <= 3
ORDER BY rank, local_hour
```

</details>

## (c) HHS week-over-week boardings

| week_start | service_days | boardings | change | change_pct | incomplete_trips |
|---|---|---|---|---|---|
| 2026-10-26 | 7 | 9807 |  |  | 0 |
| 2026-11-02 | 7 | 9796 | -11 | -0.11 | 30 |

<details><summary>SQL</summary>

```sql
-- Weeks start Monday, on the client's local service date.
SELECT week_start,
       COUNT(DISTINCT service_date)                                    AS service_days,
       SUM(boardings)                                                  AS boardings,
       SUM(boardings) - LAG(SUM(boardings)) OVER (ORDER BY week_start) AS change,
       ROUND(100.0 * (SUM(boardings) - LAG(SUM(boardings)) OVER (ORDER BY week_start))
             / LAG(SUM(boardings)) OVER (ORDER BY week_start), 2)      AS change_pct,
       SUM(incomplete_trips)                                           AS incomplete_trips
FROM curated_dev_operations.route_day_capacity
WHERE client_code = 'HHS'
GROUP BY week_start
ORDER BY week_start
```

</details>

## Data quality: flagged on the last arrival day (replay-2026-11-10)

Only the checks of this last run, which read only the rows that arrived that day. Counts for the whole sample are in [docs/data_quality_findings.md](../docs/data_quality_findings.md); every check of every run is in [dq_results.csv](dq_results.csv).

| check | source | severity | status | rows | details |
|---|---|---|---|---|---|
| badge_affiliation_inconsistent | badge_taps | warn | flagged | 1798 | badges (in this batch) whose affiliation changes between taps; rider-type reporting withheld |
| counts_sent_as_text | shuttleops | warn | flagged | 4 | type drift, values cast safely |
| duplicate_tap_content | badge_taps | warn | flagged | 2 | same badge, vehicle and second under two tap_ids |
| incomplete_trips | reconciliation | warn | flagged | 88 | of 3740 trips; late data may complete them |
| negative_load_visits | reconciliation | warn | flagged | 370 | alightings exceed boardings so far in trip (counter error); floored at 0 |
| stop_code_missing_leading_zero | ridelink | warn | flagged | 3 | left-padded to 4 characters |
| stop_inferred_from_gps | shuttleops | warn | flagged | 2 | nearest stop on route within 150 m |
| unknown_vehicle | shuttleops | warn | flagged | 5 | HHS 9999: 5 visits, 18 boardings (kept, billed) |
