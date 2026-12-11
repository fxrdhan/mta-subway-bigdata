SELECT NOT EXISTS (SELECT FROM :"warehouse_schema".snapshot_load) AS first_load \gset

\if :first_load
    INSERT INTO :"warehouse_schema".dim_date
        (service_date, calendar_year, calendar_month, iso_day_of_week, is_weekend)
    SELECT service_date, extract(year FROM service_date), extract(month FROM service_date),
           extract(isodow FROM service_date), extract(isodow FROM service_date) >= 6
    FROM (SELECT DISTINCT transit_timestamp::date AS service_date FROM ridership_detail_stage) AS dates;

    INSERT INTO :"warehouse_schema".dim_station
        (station_complex_id, station_complex, borough, latitude, longitude)
    WITH station_versions AS (
        SELECT station_complex_id, station_complex, borough, latitude, longitude,
               max(transit_hour_utc) AS latest_hour
        FROM ridership_detail_stage
        GROUP BY station_complex_id, station_complex, borough, latitude, longitude
    )
    SELECT DISTINCT ON (station_complex_id)
        station_complex_id, station_complex, borough, latitude, longitude
    FROM station_versions
    ORDER BY station_complex_id, latest_hour DESC, station_complex, borough, latitude, longitude;

    INSERT INTO :"warehouse_schema".dim_fare (payment_method, fare_class_category)
    SELECT DISTINCT payment_method, fare_class_category FROM ridership_detail_stage;

    -- Output columns are shared with the notebook Parquet schema.
    INSERT INTO :"warehouse_schema".fact_ridership_detail (:input_columns)
    SELECT :input_columns
    FROM ridership_detail_stage
    ORDER BY transit_hour_utc, station_complex_id, payment_method, fare_class_category;

    INSERT INTO :"warehouse_schema".snapshot_load (snapshot_id, manifest_sha256, parquet_sha256, row_count)
    VALUES (:'snapshot_id', :'manifest_sha256', :'parquet_sha256', :expected_rows);
\endif

SELECT count(*) = 1 AND bool_and(
    snapshot_id = :'snapshot_id' AND manifest_sha256 = :'manifest_sha256'
    AND parquet_sha256 = :'parquet_sha256' AND row_count = :expected_rows
) AS provenance_matches
FROM :"warehouse_schema".snapshot_load \gset

\if :provenance_matches
\else
    DO $$ BEGIN
        RAISE EXCEPTION 'Skema Tubes sudah memuat snapshot atau Parquet lain.';
    END $$;
\endif
