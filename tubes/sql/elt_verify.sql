WITH layer_counts AS (
    SELECT
        (SELECT count(*) FROM tubes_elt_raw.ridership) AS raw_rows,
        (SELECT count(*) FROM tubes_elt_raw.weather_response) AS raw_weather_responses,
        (SELECT sum(jsonb_array_length(payload::jsonb -> 'hourly' -> 'time'))
           FROM tubes_elt_raw.weather_response) AS raw_weather_hours,
        (SELECT count(*) FROM tubes_elt_staging.ridership) AS staging_rows,
        (SELECT count(*) FROM tubes_elt_staging.weather_hourly) AS staging_weather_hours
)
SELECT layer_counts.*,
       raw_rows = :expected_rows AND staging_rows = :expected_rows
       AND raw_weather_responses = 1 AND raw_weather_hours = :expected_raw_weather_hours
       AND staging_weather_hours = :expected_staging_weather_hours
       AND EXISTS (
           SELECT FROM tubes_elt_raw.snapshot_run
           WHERE snapshot_id = :'snapshot_id' AND manifest_sha256 = :'manifest_sha256'
             AND raw_loaded_at <= staging_built_at AND staging_built_at <= mart_published_at
       ) AS layers_passed
FROM layer_counts \gset

\echo 'ELT raw rows=' :raw_rows ' raw weather responses=' :raw_weather_responses ' raw weather hours=' :raw_weather_hours ' staging rows=' :staging_rows ' staging weather hours=' :staging_weather_hours ' passed=' :layers_passed

\if :layers_passed
\else
    DO $$ BEGIN
        RAISE EXCEPTION 'Raw atau staging berbeda dari manifest snapshot.';
    END $$;
\endif
