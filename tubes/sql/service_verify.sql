WITH totals AS (
    SELECT count(*) AS station_hours, sum(ridership) AS rides, sum(transfers) AS transfers,
           count(arrivals) AS observed, count(sum_delay_s) AS comparable,
           sum(arrivals) AS stops, sum(scheduled_matches) AS matched_stops,
           sum(late_arrivals) AS late_stops, count(DISTINCT station_complex_id) AS stations
    FROM :"warehouse_schema".fact_station_hour
)
SELECT totals.*, station_hours > 0 AND rides = :expected_ridership AND transfers = :expected_transfers
       AND comparable > 0 AND matched_stops > 0
       AND (SELECT count(*) FROM :"warehouse_schema".ridership_service_detail) = :expected_rows
       AND (:expected_rows <> 3517710 OR
            (station_hours, observed, comparable, stops, matched_stops, late_stops, stations)
            = (597660, 591607, 564788, 10767813, 8592746, 1062377, 428)) AS service_valid
FROM totals \gset
\echo :warehouse_schema 'station-hours=' :station_hours 'observed=' :observed 'comparable=' :comparable 'rides=' :rides 'matched stops=' :matched_stops 'late=' :late_stops
\if :service_valid
\else
    DO $$ BEGIN RAISE EXCEPTION 'Cakupan atau volume fakta stasiun per jam berbeda'; END $$;
\endif
