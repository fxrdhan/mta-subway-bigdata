WITH weather_json AS (
    SELECT payload::jsonb -> 'hourly' AS hourly
    FROM tubes_raw_weather
),
weather_source AS (
    SELECT
        point.epoch::bigint AS epoch,
        (hourly -> 'temperature_2m' ->> (point.idx - 1)::int)::double precision AS temperature_2m_c,
        (hourly -> 'weather_code' ->> (point.idx - 1)::int)::bigint AS weather_code,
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
),
ridership AS (
    SELECT
        transit_timestamp::timestamp AS transit_timestamp,
        transit_mode,
        station_complex_id,
        station_complex,
        borough,
        payment_method,
        fare_class_category,
        ridership::double precision AS ridership,
        transfers::double precision AS transfers,
        latitude::double precision AS latitude,
        longitude::double precision AS longitude,
        georeference,
        transit_timestamp::timestamp AT TIME ZONE current_setting('tubes.snapshot_timezone') AS transit_hour_utc
    FROM tubes_raw_ridership
)
SELECT
    ridership.*,
    weather_hours.temperature_2m_c,
    weather_hours.weather_code,
    weather_hours.precipitation_mm,
    weather_hours.rain_mm,
    weather_hours.snowfall_cm
FROM ridership
LEFT JOIN weather_hours USING (transit_hour_utc)
