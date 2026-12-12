INSERT INTO tubes_elt_mart.fact_station_hour
WITH volumes AS (
    SELECT transit_hour_utc, station_complex_id, service_date,
           extract(hour FROM transit_timestamp)::smallint AS local_hour,
           sum(ridership)::bigint AS ridership, sum(transfers)::bigint AS transfers,
           max(temperature_2m_c) AS temperature_2m_c, max(weather_code) AS weather_code,
           max(precipitation_mm) AS precipitation_mm, max(rain_mm) AS rain_mm, max(snowfall_cm) AS snowfall_cm
    FROM tubes_elt_mart.fact_ridership_detail
    GROUP BY 1, 2, 3, 4
)
SELECT v.*, g.arrivals, g.scheduled_matches, g.late_arrivals, g.sum_delay_s
FROM volumes v LEFT JOIN tubes_elt_staging.gtfs_hourly g USING (transit_hour_utc, station_complex_id)
ORDER BY transit_hour_utc, station_complex_id;
