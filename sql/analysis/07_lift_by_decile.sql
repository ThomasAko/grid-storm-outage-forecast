-- Test years: share of all customer-hours in each decile of expected
-- customer-hours. The top decile should hold most of the outage burden.
WITH ranked AS (
  SELECT customer_hours, severity,
         NTILE(10) OVER (ORDER BY expected_ch DESC) AS decile
  FROM predictions
  WHERE split = 'test' AND has_forecast
),
totals AS (SELECT SUM(customer_hours) AS all_ch, SUM(CASE WHEN severity >= 3 THEN 1 ELSE 0 END) AS all_major FROM ranked)
SELECT
  decile,
  COUNT(*)                                                               AS county_days,
  ROUND(100.0 * SUM(customer_hours) / NULLIF(MAX(t.all_ch), 0), 1)       AS pct_of_customer_hours,
  ROUND(100.0 * SUM(CASE WHEN severity >= 3 THEN 1 ELSE 0 END) / NULLIF(MAX(t.all_major), 0), 1) AS pct_of_major_days
FROM ranked CROSS JOIN totals t
GROUP BY decile
ORDER BY decile;
