SET LOCAL enable_hashjoin = off;

WITH comparison AS (
    SELECT count(*) AS matched_rows,
           count(*) FILTER (WHERE ROW(etl.*) IS DISTINCT FROM ROW(elt.*)) AS differing_rows
    FROM tubes_etl.fact_ridership_detail AS etl
    JOIN tubes_elt_mart.fact_ridership_detail AS elt
    USING (transit_hour_utc, station_complex_id, payment_method, fare_class_category)
)
SELECT matched_rows, differing_rows,
       matched_rows = :expected_rows AND differing_rows = 0 AS parity_passed
FROM comparison \gset

\echo 'ETL vs ELT matched rows=' :matched_rows ' differing rows=' :differing_rows ' passed=' :parity_passed

\if :parity_passed
\else
    DO $$ BEGIN
        RAISE EXCEPTION 'Data warehouse ETL dan mart ELT memiliki hasil berbeda.';
    END $$;
\endif
