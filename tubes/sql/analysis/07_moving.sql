WITH days AS (
    SELECT service_date,sum(ridership) AS rides
    FROM tubes_elt_mart.fact_station_hour GROUP BY 1
)
SELECT service_date,rides,round(avg(rides) OVER
       (ORDER BY service_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW),2) AS moving_7d
FROM days ORDER BY service_date DESC LIMIT 10;
