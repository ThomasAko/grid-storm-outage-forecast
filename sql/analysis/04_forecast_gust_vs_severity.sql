-- How outage severity climbs with the day-ahead forecast peak gust (HRRR).
-- Shows why the gust rule of thumb works, and why it is blunt.
SELECT
  CASE
    WHEN fc_gust_max < 10 THEN 'a) <10 m/s'
    WHEN fc_gust_max < 15 THEN 'b) 10-15 m/s'
    WHEN fc_gust_max < 20 THEN 'c) 15-20 m/s'
    WHEN fc_gust_max < 25 THEN 'd) 20-25 m/s'
    WHEN fc_gust_max < 30 THEN 'e) 25-30 m/s'
    ELSE 'f) 30+ m/s'
  END                                                                   AS forecast_gust_band,
  COUNT(*)                                                              AS county_days,
  ROUND(100.0 * AVG(CASE WHEN severity >= 1 THEN 1.0 ELSE 0.0 END), 3)  AS pct_minor_or_worse,
  ROUND(100.0 * AVG(CASE WHEN severity >= 3 THEN 1.0 ELSE 0.0 END), 3)  AS pct_major_or_worse,
  ROUND(AVG(customer_hours), 0)                                         AS avg_customer_hours
FROM features
WHERE has_forecast
GROUP BY 1
ORDER BY 1;
