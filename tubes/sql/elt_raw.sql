CREATE SCHEMA tubes_elt_raw;

CREATE TABLE tubes_elt_raw.ridership (
    transit_timestamp text NOT NULL,
    transit_mode text NOT NULL,
    station_complex_id text NOT NULL,
    station_complex text NOT NULL,
    borough text NOT NULL,
    payment_method text NOT NULL,
    fare_class_category text NOT NULL,
    ridership text NOT NULL,
    transfers text NOT NULL,
    latitude text NOT NULL,
    longitude text NOT NULL,
    georeference text NOT NULL,
    _source_file text NOT NULL DEFAULT current_setting('mta.source_file'),
    _loaded_at timestamptz NOT NULL DEFAULT statement_timestamp()
);

CREATE TABLE tubes_elt_raw.weather_response (
    payload text NOT NULL,
    _source_file text NOT NULL DEFAULT current_setting('mta.source_file'),
    _loaded_at timestamptz NOT NULL DEFAULT statement_timestamp()
);

CREATE TABLE tubes_elt_raw.snapshot_run (
    snapshot_id text PRIMARY KEY,
    manifest_sha256 text NOT NULL,
    raw_loaded_at timestamptz NOT NULL,
    staging_built_at timestamptz,
    mart_published_at timestamptz
);
