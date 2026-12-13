CREATE TABLE :"warehouse_schema".station_features (
    transit_hour_utc timestamptz NOT NULL,
    station_complex_id text NOT NULL,
    ridership_norm double precision NOT NULL CHECK (ridership_norm BETWEEN 0 AND 1),
    transfers_norm double precision NOT NULL CHECK (transfers_norm BETWEEN 0 AND 1),
    is_outlier boolean NOT NULL,
    is_weekend boolean NOT NULL,
    is_commute boolean NOT NULL,
    weather_rain boolean NOT NULL,
    weather_snow_only boolean NOT NULL,
    weather_other boolean NOT NULL,
    transfer_share double precision CHECK (transfer_share BETWEEN 0 AND 1),
    late_share double precision CHECK (late_share BETWEEN 0 AND 1),
    has_arrival boolean NOT NULL,
    has_schedule boolean NOT NULL,
    PRIMARY KEY (transit_hour_utc, station_complex_id),
    FOREIGN KEY (transit_hour_utc, station_complex_id)
        REFERENCES :"warehouse_schema".fact_station_hour,
    CHECK (weather_rain::int + weather_snow_only::int + weather_other::int = 1),
    CHECK (has_schedule = (late_share IS NOT NULL))
);
