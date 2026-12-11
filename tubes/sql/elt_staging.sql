CREATE SCHEMA tubes_elt_staging;

CREATE TABLE tubes_elt_staging.ridership AS
SELECT
    transit_timestamp::timestamp AS transit_timestamp,
    transit_mode,
    station_complex_id,
    station_complex,
    borough,
    payment_method,
    fare_class_category,
    ridership::numeric AS ridership,
    transfers::numeric AS transfers,
    latitude::double precision AS latitude,
    longitude::double precision AS longitude,
    georeference,
    transit_timestamp::timestamp AT TIME ZONE :'snapshot_timezone' AS transit_hour_utc
FROM tubes_elt_raw.ridership;

ALTER TABLE tubes_elt_staging.ridership
    ADD CONSTRAINT ridership_integer_counts CHECK (
        ridership = trunc(ridership) AND transfers = trunc(transfers)
    );

CREATE TABLE tubes_elt_staging.weather_hourly AS
WITH weather_json AS (
    SELECT payload::jsonb -> 'hourly' AS hourly
    FROM tubes_elt_raw.weather_response
),
weather_source AS (
    SELECT
        point.epoch::bigint AS epoch,
        (hourly -> 'temperature_2m' ->> (point.idx - 1)::int)::double precision AS temperature_2m_c,
        (hourly -> 'weather_code' ->> (point.idx - 1)::int)::smallint AS weather_code,
        (hourly -> 'precipitation' ->> (point.idx - 1)::int)::double precision AS precipitation_mm,
        (hourly -> 'rain' ->> (point.idx - 1)::int)::double precision AS rain_mm,
        (hourly -> 'snowfall' ->> (point.idx - 1)::int)::double precision AS snowfall_cm
    FROM weather_json
    CROSS JOIN LATERAL jsonb_array_elements_text(hourly -> 'time')
        WITH ORDINALITY AS point(epoch, idx)
),
weather_hours AS (
    SELECT
        to_timestamp(hour_begin.epoch) AS transit_hour_utc,
        hour_begin.temperature_2m_c,
        hour_begin.weather_code,
        hour_end.precipitation_mm,
        hour_end.rain_mm,
        hour_end.snowfall_cm
    FROM weather_source AS hour_begin
    JOIN weather_source AS hour_end ON hour_end.epoch = hour_begin.epoch + 3600
)
SELECT * FROM weather_hours
WHERE transit_hour_utc >= (:'snapshot_start'::timestamp AT TIME ZONE :'snapshot_timezone')
  AND transit_hour_utc < (:'snapshot_end'::timestamp AT TIME ZONE :'snapshot_timezone');

ALTER TABLE tubes_elt_staging.weather_hourly ADD PRIMARY KEY (transit_hour_utc);
ANALYZE tubes_elt_staging.weather_hourly;

CREATE VIEW tubes_elt_staging.ridership_weather AS
SELECT
    ridership.*,
    weather.temperature_2m_c,
    weather.weather_code,
    weather.precipitation_mm,
    weather.rain_mm,
    weather.snowfall_cm
FROM tubes_elt_staging.ridership AS ridership
LEFT JOIN tubes_elt_staging.weather_hourly AS weather USING (transit_hour_utc);

UPDATE tubes_elt_raw.snapshot_run SET staging_built_at = clock_timestamp()
WHERE snapshot_id = :'snapshot_id';
