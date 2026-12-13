-- Checks on the actual warehouse, independently of the comparison of the two paths.
CREATE TABLE :"warehouse_schema".quality_result (
    phase text NOT NULL, rule text NOT NULL, violations bigint NOT NULL CHECK(violations >= 0),
    status text GENERATED ALWAYS AS (CASE WHEN violations=0 THEN 'PASS' ELSE 'FAIL' END) STORED,
    PRIMARY KEY (phase,rule)
);
WITH checks AS (
    SELECT count(*) AS n,
        count(*) FILTER (WHERE h.transit_hour_utc IS NULL OR h.station_complex_id IS NULL
            OR h.ridership IS NULL OR h.transfers IS NULL OR f.ridership_norm IS NULL) AS missing,
        count(*) FILTER (WHERE h.ridership<0 OR h.transfers NOT BETWEEN 0 AND h.ridership
            OR h.service_date NOT BETWEEN :'snapshot_start'::date AND :'snapshot_end'::date-1
            OR h.local_hour NOT BETWEEN 0 AND 23 OR h.rain_mm<0 OR h.snowfall_cm<0
            OR f.ridership_norm NOT BETWEEN 0 AND 1 OR f.transfers_norm NOT BETWEEN 0 AND 1
            OR f.has_schedule IS DISTINCT FROM coalesce(h.scheduled_matches>0,false)
            OR f.has_arrival IS DISTINCT FROM (h.arrivals IS NOT NULL)) AS outside,
        count(*) FILTER (WHERE d.service_date IS NULL OR s.station_complex_id IS NULL) AS orphan,
        sum(h.ridership) AS rides, sum(h.transfers) AS transfers
    FROM :"warehouse_schema".fact_station_hour h
    LEFT JOIN :"warehouse_schema".station_features f USING(transit_hour_utc,station_complex_id)
    LEFT JOIN :"warehouse_schema".dim_date d USING(service_date)
    LEFT JOIN :"warehouse_schema".dim_station s USING(station_complex_id)
), types AS (
    SELECT count(*) AS bad FROM (
        (SELECT table_name,column_name,udt_name FROM information_schema.columns
         WHERE table_schema=:'warehouse_schema' AND table_name IN
             ('fact_ridership_detail','fact_station_hour','station_features','dim_date','dim_station','dim_fare')
         EXCEPT SELECT * FROM expected_types)
        UNION ALL
        (SELECT * FROM expected_types EXCEPT SELECT table_name,column_name,udt_name
         FROM information_schema.columns WHERE table_schema=:'warehouse_schema')
    ) diff
), dist AS (
    SELECT (rides <> :expected_ridership OR transfers <> :expected_transfers
            OR (SELECT count(*) FROM :"warehouse_schema".fact_ridership_detail) <> :expected_rows)::int AS bad
    FROM checks
)
INSERT INTO :"warehouse_schema".quality_result (phase,rule,violations)
SELECT phase,rule,value FROM checks c CROSS JOIN :"warehouse_schema".journal_profile j
CROSS JOIN LATERAL (VALUES
    ('before','uniqueness',j.trips_raw-j.trips_unique),
    ('before','null',j.missing_any),
    ('before','range',j.stale),
    ('before','datatype',j.bad_start),
    ('before','referential',j.unknown_station),
    ('before','distribution',(SELECT (sum(ridership)<>:expected_ridership OR sum(transfers)<>:expected_transfers
                           OR count(*)<>:expected_rows)::int FROM :"warehouse_schema".fact_ridership_detail)),
    ('after','uniqueness',(SELECT count(*) FROM (
        SELECT 1 FROM :"warehouse_schema".fact_station_hour GROUP BY transit_hour_utc,station_complex_id
        HAVING count(*)>1) duplicate_keys)),
    ('after','null',c.missing),
    ('after','range',c.outside),
    ('after','datatype',(SELECT bad FROM types)),
    ('after','referential',c.orphan),
    ('after','distribution',(SELECT bad FROM dist))
) v(phase,rule,value);
SELECT phase,rule,violations,status FROM :"warehouse_schema".quality_result ORDER BY phase DESC,rule;
SELECT count(*)=6 AND bool_and(status='PASS') AS all_pass FROM :"warehouse_schema".quality_result
WHERE phase='after' \gset
\if :all_pass
\else
    DO $$ BEGIN RAISE EXCEPTION 'Quality gate failed'; END $$;
\endif
