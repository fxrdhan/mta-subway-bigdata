CREATE SCHEMA IF NOT EXISTS :"warehouse_schema";

CREATE TABLE IF NOT EXISTS :"warehouse_schema".dim_date (
    service_date date PRIMARY KEY,
    calendar_year smallint NOT NULL,
    calendar_month smallint NOT NULL,
    iso_day_of_week smallint NOT NULL,
    is_weekend boolean NOT NULL
);

CREATE TABLE IF NOT EXISTS :"warehouse_schema".dim_station (
    station_complex_id text PRIMARY KEY,
    station_complex text NOT NULL,
    borough text NOT NULL,
    latitude double precision NOT NULL,
    longitude double precision NOT NULL
);

CREATE TABLE IF NOT EXISTS :"warehouse_schema".dim_fare (
    payment_method text NOT NULL,
    fare_class_category text NOT NULL,
    PRIMARY KEY (payment_method, fare_class_category)
);

CREATE TABLE IF NOT EXISTS :"warehouse_schema".fact_ridership_detail (
    transit_timestamp timestamp NOT NULL,
    transit_mode text NOT NULL,
    station_complex_id text NOT NULL,
    station_complex text NOT NULL,
    borough text NOT NULL,
    payment_method text NOT NULL,
    fare_class_category text NOT NULL,
    ridership bigint NOT NULL,
    transfers bigint NOT NULL,
    latitude double precision NOT NULL,
    longitude double precision NOT NULL,
    georeference text NOT NULL,
    transit_hour_utc timestamptz NOT NULL,
    temperature_2m_c double precision NOT NULL,
    weather_code smallint NOT NULL,
    precipitation_mm double precision NOT NULL,
    rain_mm double precision NOT NULL,
    snowfall_cm double precision NOT NULL,
    service_date date GENERATED ALWAYS AS (transit_timestamp::date) STORED NOT NULL,
    CONSTRAINT fact_detail_pk PRIMARY KEY
        (transit_hour_utc, station_complex_id, payment_method, fare_class_category),
    CONSTRAINT fact_detail_date_fk FOREIGN KEY (service_date)
        REFERENCES :"warehouse_schema".dim_date (service_date),
    CONSTRAINT fact_detail_station_fk FOREIGN KEY (station_complex_id)
        REFERENCES :"warehouse_schema".dim_station (station_complex_id),
    CONSTRAINT fact_detail_fare_fk FOREIGN KEY (payment_method, fare_class_category)
        REFERENCES :"warehouse_schema".dim_fare (payment_method, fare_class_category)
);

CREATE TABLE IF NOT EXISTS :"warehouse_schema".snapshot_load (
    snapshot_id text PRIMARY KEY,
    manifest_sha256 text NOT NULL,
    parquet_sha256 text NOT NULL,
    row_count bigint NOT NULL,
    loaded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
