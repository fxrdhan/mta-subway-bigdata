SELECT to_char(service_date,'YYYY-MM') AS month, count(DISTINCT service_date) AS days,
       sum(ridership) AS rides, sum(transfers) AS transfers,
       round(sum(ridership)/count(DISTINCT service_date),2) AS daily_mean
FROM tubes_elt_mart.fact_ridership_detail
GROUP BY 1 ORDER BY 1;
