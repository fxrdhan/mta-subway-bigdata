-- Only matched station-hours enter the analysis. Compare every hour with a
-- late arrival to its own station's reference hours over the fixed snapshot.
CREATE MATERIALIZED VIEW IF NOT EXISTS tubes_elt_mart.dashboard_ridership_service AS
WITH counts AS (
    SELECT transit_hour_utc, station_complex_id, payment_method, sum(ridership)::bigint AS rides
    FROM tubes_elt_mart.fact_ridership_detail
    GROUP BY 1, 2, 3
), eligible AS (
    SELECT s.transit_hour_utc, s.service_date, s.local_hour, s.station_complex_id, b.borough,
           d.is_weekend, s.late_arrivals > 0 AS delayed,
           CASE WHEN s.rain_mm > 0 THEN 'Hujan' ELSE 'Kering' END AS weather_condition
    FROM tubes_elt_mart.fact_station_hour s
    JOIN tubes_elt_mart.dim_station b USING (station_complex_id)
    JOIN tubes_elt_mart.dim_date d USING (service_date)
    WHERE s.scheduled_matches > 0 AND (rain_mm > 0 OR (precipitation_mm=0 AND snowfall_cm=0))
), paired AS (
    SELECT e.*, m.payment_method, coalesce(c.rides, 0) AS rides,
           avg(coalesce(c.rides, 0)) FILTER (WHERE NOT e.delayed) OVER (
               PARTITION BY e.station_complex_id, e.local_hour, e.is_weekend, e.weather_condition, m.payment_method
           ) AS ref_rides
    FROM eligible e
    CROSS JOIN (SELECT DISTINCT payment_method FROM tubes_elt_mart.dim_fare) m
    LEFT JOIN counts c ON c.transit_hour_utc=e.transit_hour_utc AND c.station_complex_id=e.station_complex_id
        AND c.payment_method=m.payment_method
)
SELECT service_date::timestamp AS service_day, local_hour, borough, payment_method, weather_condition,
       CASE WHEN is_weekend THEN 'Akhir pekan' ELSE 'Hari kerja' END AS day_type,
       sum(rides)::bigint AS rides, sum(ref_rides) AS ref_rides, count(*) AS samples
FROM paired
WHERE delayed AND ref_rides IS NOT NULL
GROUP BY 1, 2, 3, 4, 5, 6;

CREATE UNIQUE INDEX IF NOT EXISTS dashboard_ridership_service_grain
    ON tubes_elt_mart.dashboard_ridership_service (service_day, local_hour, borough, payment_method);
ANALYZE tubes_elt_mart.dashboard_ridership_service;
GRANT SELECT ON tubes_elt_mart.dashboard_ridership_service TO mta_dashboard;
