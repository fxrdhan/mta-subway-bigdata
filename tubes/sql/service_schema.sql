-- One row per station and hour, irrespective of payment method or fare class.
CREATE TABLE :"warehouse_schema".fact_station_hour (
    transit_hour_utc timestamptz NOT NULL,
    station_complex_id text NOT NULL REFERENCES :"warehouse_schema".dim_station,
    service_date date NOT NULL REFERENCES :"warehouse_schema".dim_date,
    local_hour smallint NOT NULL CHECK (local_hour BETWEEN 0 AND 23),
    ridership bigint NOT NULL,
    transfers bigint NOT NULL,
    temperature_2m_c double precision NOT NULL,
    weather_code smallint NOT NULL,
    precipitation_mm double precision NOT NULL,
    rain_mm double precision NOT NULL,
    snowfall_cm double precision NOT NULL,
    arrivals integer,
    scheduled_matches integer,
    late_arrivals integer,
    sum_delay_s bigint,
    PRIMARY KEY (transit_hour_utc, station_complex_id),
    CHECK ((arrivals IS NULL AND scheduled_matches IS NULL AND late_arrivals IS NULL AND sum_delay_s IS NULL)
        OR (arrivals IS NOT NULL AND scheduled_matches IS NOT NULL AND late_arrivals IS NOT NULL AND
            arrivals > 0 AND scheduled_matches BETWEEN 0 AND arrivals AND late_arrivals BETWEEN 0 AND scheduled_matches
            AND (sum_delay_s IS NULL) = (scheduled_matches = 0)))
);

CREATE VIEW :"warehouse_schema".ridership_service_detail AS
SELECT f.*, h.arrivals, h.scheduled_matches, h.late_arrivals, h.sum_delay_s
FROM :"warehouse_schema".fact_ridership_detail f
JOIN :"warehouse_schema".fact_station_hour h USING (transit_hour_utc, station_complex_id);
