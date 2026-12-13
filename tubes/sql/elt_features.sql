INSERT INTO tubes_elt_mart.station_features
WITH stats AS (
    SELECT min(ridership) AS lo, max(ridership) AS hi,
           min(transfers) AS t_lo, max(transfers) AS t_hi,
           percentile_cont(ARRAY[0.25, 0.75]) WITHIN GROUP (ORDER BY ridership) AS q
    FROM tubes_elt_mart.fact_station_hour
)
SELECT transit_hour_utc, station_complex_id,
       (ridership-lo)::float8 / greatest(1,hi-lo),
       (transfers-t_lo)::float8 / greatest(1,t_hi-t_lo),
       ridership NOT BETWEEN q[1]-1.5*(q[2]-q[1]) AND q[2]+1.5*(q[2]-q[1]),
       extract(isodow FROM service_date) >= 6,
       local_hour IN (7,8,9,16,17,18),
       rain_mm > 0, rain_mm <= 0 AND snowfall_cm > 0, rain_mm <= 0 AND snowfall_cm <= 0,
       transfers::float8 / nullif(ridership,0),
       late_arrivals::float8 / nullif(scheduled_matches,0),
       arrivals IS NOT NULL, coalesce(scheduled_matches>0,false)
FROM tubes_elt_mart.fact_station_hour CROSS JOIN stats;
