-- A holiday override, a train from the previous service day, duplicate
-- observations, missing schedules, implausible arrivals.
CREATE TEMP TABLE gtfs_period AS SELECT date '2026-01-01' AS start_day, date '2026-01-04' AS end_day;
CREATE TABLE tubes_elt_raw.gtfs_complexes (complex_id text, gtfs_stop_ids text);
INSERT INTO tubes_elt_raw.gtfs_complexes VALUES ('1', '101; R52');
CREATE TABLE tubes_elt_raw.gtfs_calendar
    (service_id text, monday text, tuesday text, wednesday text, thursday text, friday text,
     saturday text, sunday text, start_date text, end_date text);
INSERT INTO tubes_elt_raw.gtfs_calendar VALUES
    ('Weekday','1','1','1','1','1','0','0','20251201','20260516'),
    ('Sunday','0','0','0','0','0','0','1','20251201','20260516');
CREATE TABLE tubes_elt_raw.gtfs_calendar_dates (service_id text, date text, exception_type text);
INSERT INTO tubes_elt_raw.gtfs_calendar_dates VALUES ('Weekday','20260101','2'),('Sunday','20260101','1');
CREATE TABLE tubes_elt_raw.gtfs_trips (trip_id text, route_id text, direction_id text, service_id text);
INSERT INTO tubes_elt_raw.gtfs_trips VALUES
    ('WK_048000_1..S','1','1','Weekday'),('SU_048000_1..S','1','1','Sunday'),
    ('WK_143000_R..S','R','1','Weekday');
CREATE TABLE tubes_elt_raw.gtfs_stop_times (trip_id text, stop_id text, arrival_time text);
INSERT INTO tubes_elt_raw.gtfs_stop_times VALUES
    ('WK_048000_1..S','101S','08:10:00'), ('SU_048000_1..S','101S','08:05:00'),
    ('WK_143000_R..S','R52S','24:15:00');
CREATE TABLE tubes_elt_raw.gtfs_rt_trips (trip_uid text, start_time text, route_id text, direction_id text);
INSERT INTO tubes_elt_raw.gtfs_rt_trips
SELECT uid, extract(epoch FROM t::timestamptz)::bigint, route, '1' FROM (VALUES
    ('a','2026-01-01 08:00Z','1'), ('b','2026-01-02 08:00Z','1'),
    ('c','2025-12-31 23:50Z','R'), ('a','2026-01-01 08:00Z','1')) v(uid,t,route);
CREATE TABLE tubes_elt_raw.gtfs_rt_stop_times (trip_uid text, stop_id text, arrival_time text, marked_past text);
INSERT INTO tubes_elt_raw.gtfs_rt_stop_times
SELECT uid, stop, extract(epoch FROM t::timestamptz)::bigint, extract(epoch FROM t::timestamptz)::bigint+lag_s
FROM (VALUES
    ('a','101S','2026-01-01 13:11Z',8), ('a','101S','2026-01-01 13:11Z',8),
    ('b','101S','2026-01-02 13:15Z',5), ('c','R52S','2026-01-01 05:14Z',4),
    ('unknown','R52N','2026-01-01 13:03Z',4), ('lost','R52N','2026-01-03 13:03Z',NULL),
    ('stale','R52N','2026-01-03 13:03Z',121),('far','R52N','2026-01-04 05:01Z',3)) v(uid,stop,t,lag_s);
\ir ../tubes/sql/gtfs_staging.sql
\ir ../tubes/sql/service_schema.sql
\ir ../tubes/sql/service_load.sql
DO $$
BEGIN
 IF (SELECT count(*) FROM tubes_elt_staging.gtfs_hourly) <> 3 OR
    (SELECT sum_delay_s FROM tubes_elt_staging.gtfs_hourly WHERE transit_hour_utc='2026-01-01 05:00Z') IS DISTINCT FROM -60 OR
    (SELECT count(*) FROM tubes_elt_mart.fact_station_hour) <> 3 OR
    NOT EXISTS (SELECT FROM tubes_elt_mart.fact_station_hour WHERE service_date='2026-01-01'
       AND arrivals=2 AND scheduled_matches=1 AND late_arrivals=1 AND sum_delay_s=360) OR
    NOT EXISTS (SELECT FROM tubes_elt_mart.fact_station_hour WHERE service_date='2026-01-02'
       AND scheduled_matches=1 AND late_arrivals=0 AND sum_delay_s=300) OR
    NOT EXISTS (SELECT FROM tubes_elt_mart.fact_station_hour WHERE service_date='2026-01-03'
       AND arrivals IS NULL AND sum_delay_s IS NULL AND ridership=40)
 THEN RAISE EXCEPTION 'GTFS service fact failed'; END IF;
END $$;
\echo 'GTFS-RT journal and schedule checks passed'

\ir ../tubes/sql/features.sql
\ir ../tubes/sql/elt_features.sql
\set profile_prefix 'CREATE TABLE tubes_elt_mart.journal_profile AS'
\ir ../tubes/sql/journal_profile.sql
\set expected_rows 3
\set expected_ridership 220
\set expected_transfers 0
BEGIN;
\ir ../tubes/sql/expected_types.sql
\ir ../tubes/sql/quality.sql
COMMIT;
DO $$ BEGIN
IF (SELECT violations FROM tubes_elt_mart.quality_result WHERE phase='before' AND rule='null') <> 1
OR (SELECT violations FROM tubes_elt_mart.quality_result WHERE phase='before' AND rule='range') <> 1
OR (SELECT count(*) FROM tubes_elt_mart.quality_result) <> 12
THEN RAISE EXCEPTION 'Missing quality evidence'; END IF;
END $$;
