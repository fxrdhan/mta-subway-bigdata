WITH ranked AS (
    SELECT s.borough,s.station_complex_id,s.station_complex,sum(h.ridership) AS rides,
           row_number() OVER (PARTITION BY s.borough ORDER BY sum(h.ridership) DESC,s.station_complex_id) AS pos
    FROM tubes_elt_mart.fact_station_hour h JOIN tubes_elt_mart.dim_station s USING(station_complex_id)
    GROUP BY s.station_complex_id
)
SELECT * FROM ranked WHERE pos<=2 ORDER BY borough,pos;
