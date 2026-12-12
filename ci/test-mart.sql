\set snapshot_id 'ci'
\set snapshot_timezone 'America/New_York'
\set snapshot_start '2026-01-01'
\set snapshot_end '2026-01-04'
\set warehouse_schema tubes_elt_mart
\set detail_input tubes_elt_staging.ridership_weather
\set input_columns 'transit_timestamp,transit_mode,station_complex_id,station_complex,borough,payment_method,fare_class_category,ridership,transfers,latitude,longitude,georeference,transit_hour_utc,temperature_2m_c,weather_code,precipitation_mm,rain_mm,snowfall_cm'
\ir ../tubes/sql/metadata.sql
SET mta.source_file='fixture.csv';
\ir ../tubes/sql/elt_raw.sql
INSERT INTO tubes_elt_raw.snapshot_run VALUES ('ci','test',now());
INSERT INTO tubes_elt_raw.ridership
SELECT ts, 'subway', '1', 'Test', 'Manhattan', 'omny', 'standard', volume, '0','40','-74','test'
FROM (VALUES ('2026-01-01 08:00','100'), ('2026-01-02 08:00','80'), ('2026-01-03 08:00','40')) AS t(ts,volume);

-- Each ERA5 accumulation belongs to the hour ending at its timestamp.
INSERT INTO tubes_elt_raw.weather_response
SELECT jsonb_build_object('hourly', jsonb_build_object(
    'time', jsonb_agg(extract(epoch FROM ts)::bigint ORDER BY ts),
    'temperature_2m', '[5,5,5,5,5,5]'::jsonb, 'weather_code', '[0,0,0,0,0,0]'::jsonb,
    'precipitation', '[0,0,0,2,0,1]'::jsonb, 'rain', '[0,0,0,2,0,0]'::jsonb,
    'snowfall', '[0,0,0,0,0,1]'::jsonb))::text
FROM generate_series('2026-01-01 13:00Z'::timestamptz,'2026-01-03 14:00Z','1 hour') AS t(ts)
WHERE extract(hour FROM ts AT TIME ZONE 'UTC') IN (13,14);

\ir ../tubes/sql/elt_staging.sql
\ir ../tubes/sql/detail_schema.sql
\ir ../tubes/sql/detail_load.sql
\ir test-gtfs.sql
\ir ../tubes/sql/analysis/01_counts.sql
\ir ../tubes/sql/analysis/02_orphans.sql
\ir ../tubes/sql/analysis/03_monthly.sql
\ir ../tubes/sql/analysis/04_top.sql
\ir ../tubes/sql/analysis/05_growth.sql
\ir ../tubes/sql/analysis/06_rank.sql
\ir ../tubes/sql/analysis/07_moving.sql
\ir ../tubes/sql/analysis/08_cross.sql
\ir ../tubes/superset/dashboard_source.sql
\ir ../tubes/superset/service_source.sql
SET search_path = tubes_elt_mart, pg_catalog;
DO $$
BEGIN
  IF (SELECT count(*) FROM fact_ridership_detail) <> 3 OR
     (SELECT sum(rides) FROM dashboard_ridership_daily) IS DISTINCT FROM 220 OR
     (SELECT count(*) FROM dashboard_ridership_weather_hourly) <> 2 OR
     (SELECT sum(rides) FROM dashboard_ridership_weather_hourly WHERE local_hour=8 AND day_type='Hari kerja'
      AND weather_condition='Hujan') IS DISTINCT FROM 80 OR
     (SELECT sum(rides) FROM dashboard_ridership_weather_hourly WHERE weather_condition='Kering')
       IS DISTINCT FROM 100 THEN
    RAISE EXCEPTION 'Unexpected MTA/ERA5 dashboard aggregates';
  END IF;
  IF EXISTS (SELECT FROM dashboard_ridership_service) THEN
    RAISE EXCEPTION 'Unmatched weather conditions must have no reference';
  END IF;
  IF has_table_privilege('mta_dashboard','fact_station_hour','SELECT') OR
     NOT has_table_privilege('mta_dashboard','dashboard_ridership_service','SELECT') OR
     has_table_privilege('mta_dashboard','fact_ridership_detail','SELECT') OR
     NOT has_table_privilege('mta_dashboard','dashboard_ridership_daily','SELECT') OR
     NOT has_table_privilege('mta_dashboard','dashboard_ridership_weather_hourly','SELECT') THEN
    RAISE EXCEPTION 'Incorrect dashboard privileges';
  END IF;
END $$;
\echo 'MTA and ERA5 mart checks passed'
-- Match the two weekdays on weather. Multiple payment methods must keep
-- the denominator unchanged, including a method with zero volume.
UPDATE fact_station_hour SET rain_mm=0, precipitation_mm=0 WHERE service_date='2026-01-02';
INSERT INTO dim_fare VALUES ('metrocard', 'standard');
REFRESH MATERIALIZED VIEW dashboard_ridership_service;
DO $$ BEGIN
  IF (SELECT count(*) FROM dashboard_ridership_service) <> 2 OR
     NOT EXISTS (SELECT FROM dashboard_ridership_service WHERE payment_method='omny'
        AND samples=1 AND rides=100 AND ref_rides=80) OR
     NOT EXISTS (SELECT FROM dashboard_ridership_service WHERE payment_method='metrocard'
        AND samples=1 AND rides=0 AND ref_rides=0)
  THEN RAISE EXCEPTION 'Station-hour pairing or zero volume mismatch'; END IF;
END $$;
\echo 'GTFS-RT dashboard pairing checks passed'
