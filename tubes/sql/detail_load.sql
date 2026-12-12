SELECT clock_timestamp() AS load_started \gset
INSERT INTO :"warehouse_schema".dim_date
    (service_date, calendar_year, calendar_month, iso_day_of_week, is_weekend)
SELECT service_date, extract(year FROM service_date), extract(month FROM service_date),
       extract(isodow FROM service_date), extract(isodow FROM service_date) >= 6
FROM (SELECT DISTINCT transit_timestamp::date AS service_date FROM :detail_input) AS dates;
SELECT meta.log_load(:'snapshot_id', (:'warehouse_schema'||'.dim_date')::regclass, :'detail_input', 'SQL', :ROW_COUNT, NULL, :'load_started') AS logged \gset
SELECT clock_timestamp() AS load_started \gset
INSERT INTO :"warehouse_schema".dim_station
    (station_complex_id, station_complex, borough, latitude, longitude)
WITH station_versions AS (
    SELECT station_complex_id, station_complex, borough, latitude, longitude,
           max(transit_hour_utc) AS latest_hour
    FROM :detail_input
    GROUP BY station_complex_id, station_complex, borough, latitude, longitude
)
SELECT DISTINCT ON (station_complex_id)
    station_complex_id, station_complex, borough, latitude, longitude
FROM station_versions
ORDER BY station_complex_id, latest_hour DESC, station_complex, borough, latitude, longitude;
SELECT meta.log_load(:'snapshot_id', (:'warehouse_schema'||'.dim_station')::regclass, :'detail_input', 'SQL', :ROW_COUNT, NULL, :'load_started') AS logged \gset
SELECT clock_timestamp() AS load_started \gset
INSERT INTO :"warehouse_schema".dim_fare (payment_method, fare_class_category)
SELECT DISTINCT payment_method, fare_class_category FROM :detail_input;
SELECT meta.log_load(:'snapshot_id', (:'warehouse_schema'||'.dim_fare')::regclass, :'detail_input', 'SQL', :ROW_COUNT, NULL, :'load_started') AS logged \gset
SELECT clock_timestamp() AS load_started \gset
INSERT INTO :"warehouse_schema".fact_ridership_detail (:input_columns)
SELECT :input_columns
FROM :detail_input
ORDER BY transit_hour_utc, station_complex_id, payment_method, fare_class_category;
SELECT meta.log_load(:'snapshot_id', (:'warehouse_schema'||'.fact_ridership_detail')::regclass, :'detail_input', 'SQL', :ROW_COUNT, NULL, :'load_started') AS logged \gset
