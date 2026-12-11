BEGIN;

CREATE MATERIALIZED VIEW IF NOT EXISTS tubes_elt_mart.dashboard_ridership_daily AS
SELECT
    calendar.service_date::timestamp AS service_day,
    fact.borough,
    fact.payment_method,
    (least(fact.ridership / 50, 20) * 50)::smallint AS rides_bin,
    sum(fact.ridership)::bigint AS rides,
    sum(fact.transfers)::bigint AS transfer_rides,
    sum(fact.ridership) FILTER (WHERE fact.payment_method = 'omny')::bigint AS omny_rides,
    count(*) AS observations
FROM tubes_elt_mart.fact_ridership_detail AS fact
JOIN tubes_elt_mart.dim_date AS calendar USING (service_date)
GROUP BY 1, 2, 3, 4;

CREATE UNIQUE INDEX IF NOT EXISTS dashboard_ridership_daily_grain
    ON tubes_elt_mart.dashboard_ridership_daily (service_day, borough, payment_method, rides_bin);
ANALYZE tubes_elt_mart.dashboard_ridership_daily;

CREATE MATERIALIZED VIEW IF NOT EXISTS tubes_elt_mart.dashboard_ridership_weather_hourly AS
WITH segment_hours AS (
    SELECT transit_hour_utc, service_date, extract(hour FROM transit_timestamp)::smallint AS local_hour,
           borough, payment_method, sum(ridership)::bigint AS rides,
           max(rain_mm) AS rain_mm, max(precipitation_mm) AS precipitation_mm, max(snowfall_cm) AS snowfall_cm
    FROM tubes_elt_mart.fact_ridership_detail
    GROUP BY 1, 2, 3, 4, 5
),
classified_hours AS (
    SELECT transit_hour_utc, service_date, local_hour,
           CASE
               WHEN max(rain_mm) > 0 THEN 'Hujan'
               WHEN max(precipitation_mm) = 0 AND max(snowfall_cm) = 0 THEN 'Kering'
           END AS weather_condition
    FROM segment_hours
    GROUP BY 1, 2, 3
),
segments AS (
    SELECT DISTINCT borough, payment_method FROM segment_hours
)
SELECT h.transit_hour_utc, h.service_date::timestamp AS service_day, h.local_hour,
       CASE WHEN calendar.is_weekend THEN 'Akhir pekan' ELSE 'Hari kerja' END AS day_type,
       h.weather_condition, s.borough, s.payment_method, coalesce(r.rides, 0) AS rides
FROM classified_hours AS h
JOIN tubes_elt_mart.dim_date AS calendar ON calendar.service_date = h.service_date
CROSS JOIN segments AS s
LEFT JOIN segment_hours AS r
    ON r.transit_hour_utc = h.transit_hour_utc AND r.borough = s.borough AND r.payment_method = s.payment_method
WHERE h.weather_condition IS NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS dashboard_ridership_weather_hourly_grain
    ON tubes_elt_mart.dashboard_ridership_weather_hourly (transit_hour_utc, borough, payment_method);
ANALYZE tubes_elt_mart.dashboard_ridership_weather_hourly;

DO $role$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'mta_dashboard') THEN
        CREATE ROLE mta_dashboard LOGIN;
    END IF;
END
$role$;

ALTER ROLE mta_dashboard IN DATABASE mta_tubes SET default_transaction_read_only = on;
GRANT CONNECT ON DATABASE mta_tubes TO mta_dashboard;
GRANT USAGE ON SCHEMA tubes_elt_mart TO mta_dashboard;
GRANT SELECT ON tubes_elt_mart.dashboard_ridership_daily,
                tubes_elt_mart.dashboard_ridership_weather_hourly TO mta_dashboard;

COMMIT;
