-- Portable SQL. ETL runs this inside DuckDB, ELT inside PostgreSQL.
-- gtfs_period contains the [start_day, end_day) of the ridership subset in New York.
CREATE TABLE tubes_elt_staging.gtfs_stations AS
SELECT trim(s.code) AS stop_code, complex_id AS station_complex_id
FROM tubes_elt_raw.gtfs_complexes
CROSS JOIN LATERAL unnest(string_to_array(gtfs_stop_ids, ';')) AS s(code)
WHERE trim(s.code) <> '';
ALTER TABLE tubes_elt_staging.gtfs_stations ADD PRIMARY KEY (stop_code);

-- Use the local service calendar, including overrides for holidays. A previous
-- service day can have stops after midnight (e.g. 25:04:30).
CREATE TEMP TABLE active_services AS
WITH days AS (
    SELECT d::date AS day_key, replace(cast(d::date AS varchar), '-', '') AS ymd,
           extract(isodow FROM d) AS dow
    FROM gtfs_period p
    CROSS JOIN LATERAL generate_series((p.start_day - 1)::timestamp,
                                       (p.end_day - 1)::timestamp, interval '1 day') AS g(d)
)
SELECT d.day_key, c.service_id
FROM days d CROSS JOIN tubes_elt_raw.gtfs_calendar c
LEFT JOIN tubes_elt_raw.gtfs_calendar_dates e ON e.service_id=c.service_id AND e.date=d.ymd
WHERE coalesce(e.exception_type, '0') <> '2' AND d.ymd BETWEEN c.start_date AND c.end_date
  AND CASE d.dow WHEN 1 THEN monday WHEN 2 THEN tuesday WHEN 3 THEN wednesday
                 WHEN 4 THEN thursday WHEN 5 THEN friday WHEN 6 THEN saturday ELSE sunday END = '1'
UNION
SELECT d.day_key, e.service_id FROM days d JOIN tubes_elt_raw.gtfs_calendar_dates e
ON e.date=d.ymd AND e.exception_type='1';

-- Journal start_time encodes a wall clock relative to midnight UTC. It is
-- NOT an arrival epoch. Convert only the scheduled service midnight to NY.
-- Only a unique match on route, direction and scheduled start is accepted.
ANALYZE active_services;
ANALYZE tubes_elt_raw.gtfs_trips;
ANALYZE tubes_elt_raw.gtfs_rt_trips;
ANALYZE tubes_elt_raw.gtfs_stop_times;
CREATE TEMP TABLE starts AS
    SELECT DISTINCT trip_uid, start_time::bigint AS start_key, route_id, direction_id
    FROM tubes_elt_raw.gtfs_rt_trips;
CREATE TEMP TABLE timetable AS
    SELECT t.trip_id, t.route_id, t.direction_id,
           extract(epoch FROM c.day_key::timestamp)::bigint
             + floor(split_part(t.trip_id, '_', 2)::integer * 0.6)::bigint AS start_key,
           extract(epoch FROM (c.day_key::timestamp AT TIME ZONE 'America/New_York'))::bigint AS midnight
    FROM tubes_elt_raw.gtfs_trips t JOIN active_services c USING (service_id);
ANALYZE starts;
ANALYZE timetable;
CREATE TEMP TABLE matched_trips AS
SELECT trip_uid, min(trip_id) AS trip_id, min(midnight) AS midnight
FROM starts JOIN timetable USING (route_id, direction_id, start_key)
GROUP BY trip_uid HAVING count(*)=1;

CREATE TEMP TABLE schedule_stops AS
SELECT trip_id, stop_id,
       min(split_part(arrival_time, ':', 1)::int * 3600
         + split_part(arrival_time, ':', 2)::int * 60
         + split_part(arrival_time, ':', 3)::int) AS arrival_s
FROM tubes_elt_raw.gtfs_stop_times
WHERE arrival_time IS NOT NULL
GROUP BY trip_id, stop_id HAVING count(*)=1;

-- Keep only a final estimate near the time the stop disappeared. Collapse
-- duplicate journals at date boundaries and discard conflicting arrivals.
CREATE TEMP TABLE observed_stops AS
SELECT trip_uid, stop_id, min(arrival_time::bigint) AS arrived
FROM tubes_elt_raw.gtfs_rt_stop_times
WHERE arrival_time IS NOT NULL AND marked_past IS NOT NULL
  AND abs(marked_past::bigint - arrival_time::bigint) <= 120
GROUP BY trip_uid, stop_id
HAVING min(arrival_time::bigint) = max(arrival_time::bigint);
ANALYZE observed_stops;
ANALYZE matched_trips;
ANALYZE schedule_stops;

CREATE TABLE tubes_elt_staging.gtfs_hourly AS
WITH estimates AS (
    SELECT to_timestamp(floor(o.arrived / 3600.0)::bigint * 3600) AS transit_hour_utc,
           b.station_complex_id, o.arrived - (t.midnight + s.arrival_s) AS delay_s
    FROM observed_stops o
    JOIN tubes_elt_staging.gtfs_stations b ON b.stop_code = left(o.stop_id, 3)
    LEFT JOIN matched_trips t ON t.trip_uid = o.trip_uid
    LEFT JOIN schedule_stops s ON s.trip_id = t.trip_id AND s.stop_id = o.stop_id
    CROSS JOIN gtfs_period p
    WHERE o.arrived >= extract(epoch FROM (p.start_day::timestamp AT TIME ZONE 'America/New_York'))::bigint
      AND o.arrived < extract(epoch FROM (p.end_day::timestamp AT TIME ZONE 'America/New_York'))::bigint
)
SELECT transit_hour_utc, station_complex_id, count(*)::integer AS arrivals,
       count(*) FILTER (WHERE abs(delay_s) <= 10800)::integer AS scheduled_matches,
       count(*) FILTER (WHERE delay_s > 300 AND delay_s <= 10800)::integer AS late_arrivals,
       sum(delay_s) FILTER (WHERE abs(delay_s) <= 10800)::bigint AS sum_delay_s
FROM estimates
GROUP BY transit_hour_utc, station_complex_id;
ALTER TABLE tubes_elt_staging.gtfs_hourly ADD PRIMARY KEY (transit_hour_utc, station_complex_id);
ANALYZE tubes_elt_staging.gtfs_hourly;
