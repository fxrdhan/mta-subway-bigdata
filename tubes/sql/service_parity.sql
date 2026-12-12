WITH compared AS (
    SELECT count(*) AS paired,
           count(*) FILTER (WHERE a IS NULL OR b IS NULL OR ROW(a.*) IS DISTINCT FROM ROW(b.*)) AS different
    FROM tubes_etl.fact_station_hour a FULL JOIN tubes_elt_mart.fact_station_hour b
        USING (transit_hour_utc, station_complex_id)
)
SELECT paired, different, paired > 0 AND different = 0 AS passed FROM compared \gset
\echo 'Station hour parity: rows=' :paired 'different=' :different
\if :passed
\else
    DO $$ BEGIN RAISE EXCEPTION 'ETL dan ELT berbeda pada fakta stasiun per jam'; END $$;
\endif
