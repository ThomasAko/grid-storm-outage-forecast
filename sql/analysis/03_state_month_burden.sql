-- Outage burden (customer-hours per customer per year) by state and month:
-- where and when crews are needed most.
WITH state_cust AS (
  SELECT state_abbr, SUM(customers) AS customers
  FROM counties
  GROUP BY state_abbr
)
SELECT
  f.state_abbr,
  MONTH(f.local_date)                                                  AS month,
  ROUND(SUM(f.customer_hours) / NULLIF(MAX(s.customers), 0) / COUNT(DISTINCT f.year), 3) AS cust_hours_per_customer_per_year,
  SUM(CASE WHEN f.severity >= 3 THEN 1 ELSE 0 END)                     AS major_county_days
FROM features f
JOIN state_cust s ON s.state_abbr = f.state_abbr
GROUP BY f.state_abbr, MONTH(f.local_date)
ORDER BY cust_hours_per_customer_per_year DESC
LIMIT 40;
