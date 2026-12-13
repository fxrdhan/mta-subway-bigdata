SELECT s.borough,d.is_weekend,count(DISTINCT h.service_date) AS days,
       sum(h.ridership) AS rides,
       round(sum(h.ridership)/count(DISTINCT h.service_date),2) AS rides_per_day
FROM tubes_elt_mart.fact_station_hour h
JOIN tubes_elt_mart.dim_station s USING(station_complex_id)
JOIN tubes_elt_mart.dim_date d USING(service_date)
GROUP BY s.borough,d.is_weekend ORDER BY s.borough,d.is_weekend;
