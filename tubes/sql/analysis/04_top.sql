SELECT s.station_complex_id,s.station_complex,s.borough,sum(f.ridership) AS rides
FROM tubes_elt_mart.fact_station_hour f
JOIN tubes_elt_mart.dim_station s USING(station_complex_id)
GROUP BY s.station_complex_id ORDER BY rides DESC,s.station_complex_id LIMIT 10;
