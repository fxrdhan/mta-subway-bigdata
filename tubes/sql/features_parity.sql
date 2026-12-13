DO $$
BEGIN
    IF EXISTS (
        SELECT FROM tubes_etl.station_features a FULL JOIN tubes_elt_mart.station_features b
        USING (transit_hour_utc,station_complex_id)
        WHERE ROW(a.*) IS DISTINCT FROM ROW(b.*)
    ) OR (SELECT count(*) FROM tubes_etl.station_features) <>
         (SELECT count(*) FROM tubes_etl.fact_station_hour)
    THEN RAISE EXCEPTION 'Features differ or not all station-hours are represented'; END IF;
END $$;
