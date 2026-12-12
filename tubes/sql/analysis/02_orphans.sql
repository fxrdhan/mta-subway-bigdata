SELECT count(*) AS details,
       count(*) FILTER (WHERE d.service_date IS NULL) AS missing_date,
       count(*) FILTER (WHERE s.station_complex_id IS NULL) AS missing_station,
       count(*) FILTER (WHERE p.payment_method IS NULL) AS missing_fare
FROM tubes_elt_mart.fact_ridership_detail f
LEFT JOIN tubes_elt_mart.dim_date d USING(service_date)
LEFT JOIN tubes_elt_mart.dim_station s USING(station_complex_id)
LEFT JOIN tubes_elt_mart.dim_fare p USING(payment_method,fare_class_category);
