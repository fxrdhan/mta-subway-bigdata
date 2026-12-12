-- Run inside DuckDB (ETL) or PostgreSQL (ELT), while the actual intermediate tables exist.
:profile_prefix SELECT
    (SELECT count(*) FROM tubes_elt_raw.gtfs_rt_trips) AS trips_raw,
    (SELECT count(*) FROM starts) AS trips_unique,
    (SELECT count(*) FROM tubes_elt_raw.gtfs_rt_trips WHERE start_time::bigint IS NULL) AS bad_start,
    count(*) FILTER (WHERE stop_id IS NULL OR left(stop_id,3) NOT IN
        (SELECT stop_code FROM tubes_elt_staging.gtfs_stations)) AS unknown_station,
    count(*) AS stops_raw,
    count(*) FILTER (WHERE arrival_time IS NULL) AS missing_arrival,
    count(*) FILTER (WHERE marked_past IS NULL) AS missing_mark,
    count(*) FILTER (WHERE arrival_time IS NULL OR marked_past IS NULL) AS missing_any,
    count(*) FILTER (WHERE abs(marked_past::bigint-arrival_time::bigint)>120) AS stale,
    (SELECT count(*) FROM observed_stops) AS stops_clean,
    (SELECT count(*) FROM tubes_elt_staging.gtfs_hourly) AS hours_gtfs
FROM tubes_elt_raw.gtfs_rt_stop_times;
