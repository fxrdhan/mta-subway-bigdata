-- Run on the source and destination using the same PostgreSQL major version.
BEGIN READ ONLY;
SET LOCAL TIME ZONE 'UTC';
SET LOCAL search_path = tubes_elt_mart, pg_catalog;
SELECT 'columns', count(*) FROM information_schema.columns
WHERE table_schema = 'tubes_elt_mart' AND table_name = 'fact_ridership_detail';
SELECT contype, convalidated, pg_get_constraintdef(oid) FROM pg_constraint
WHERE conrelid = 'fact_ridership_detail'::regclass ORDER BY conname;
SELECT 'fact', count(*), min(service_date), max(service_date), sum(ridership), sum(transfers),
       count(*) FILTER (WHERE rain_mm IS NULL), sum(hashtextextended(f::text, 0))
FROM fact_ridership_detail AS f;
SELECT 'dates', count(*), sum(hashtextextended(d::text, 0)) FROM dim_date AS d;
SELECT 'fares', count(*), sum(hashtextextended(d::text, 0)) FROM dim_fare AS d;
SELECT 'stations', count(*), sum(hashtextextended(d::text, 0)) FROM dim_station AS d;
SELECT 'daily', count(*), sum(rides), sum(observations), sum(hashtextextended(d::text, 0))
FROM dashboard_ridership_daily AS d;
SELECT 'weather', count(*), count(DISTINCT transit_hour_utc), sum(rides),
       sum(hashtextextended(w::text, 0)) FROM dashboard_ridership_weather_hourly AS w;
SELECT 'february', sum(rides), sum(rides) FILTER (WHERE borough='Manhattan'),
       sum(rides) FILTER (WHERE borough='Manhattan' AND payment_method='omny')
FROM dashboard_ridership_daily WHERE service_day >= '2026-02-01' AND service_day < '2026-03-01';
SELECT 'reader', has_table_privilege('mta_dashboard','dashboard_ridership_daily','SELECT'),
       has_table_privilege('mta_dashboard','dashboard_ridership_weather_hourly','SELECT'),
       has_table_privilege('mta_dashboard','fact_ridership_detail','SELECT'),
       has_schema_privilege('mta_dashboard','tubes_elt_mart','CREATE');
SELECT 'service', count(*), sum(ridership), sum(scheduled_matches), sum(late_arrivals),
       sum(hashtextextended(s::text,0)) FROM fact_station_hour s;
SELECT 'pairs', count(*), sum(samples), sum(rides), sum(hashtextextended(d::text,0))
FROM dashboard_ridership_service d;
COMMIT;
