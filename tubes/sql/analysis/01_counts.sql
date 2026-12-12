WITH actual(relation, n) AS (
    SELECT 'dim_date',count(*) FROM tubes_elt_mart.dim_date UNION ALL
    SELECT 'dim_station',count(*) FROM tubes_elt_mart.dim_station UNION ALL
    SELECT 'dim_fare',count(*) FROM tubes_elt_mart.dim_fare UNION ALL
    SELECT 'fact_ridership_detail',count(*) FROM tubes_elt_mart.fact_ridership_detail UNION ALL
    SELECT 'fact_station_hour',count(*) FROM tubes_elt_mart.fact_station_hour UNION ALL
    SELECT 'station_features',count(*) FROM tubes_elt_mart.station_features
)
SELECT relation,n AS actual_rows,l.rows_loaded AS logged_rows,n-l.rows_loaded AS difference
FROM actual LEFT JOIN meta.load_log l ON l.target_table='tubes_elt_mart.'||relation
ORDER BY relation;
