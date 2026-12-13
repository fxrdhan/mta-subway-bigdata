WITH monthly AS (
    SELECT date_trunc('month',service_date::timestamp)::date AS month,
           sum(ridership) AS rides, sum(ridership)/count(DISTINCT service_date) AS per_day
    FROM tubes_elt_mart.fact_station_hour GROUP BY 1
)
SELECT month,rides,lag(rides) OVER w AS prior,
       round(100*(rides/nullif(lag(rides) OVER w,0)-1),2) AS total_change_pct,
       round(100*(per_day/nullif(lag(per_day) OVER w,0)-1),2) AS daily_change_pct
FROM monthly WINDOW w AS (ORDER BY month) ORDER BY month;
