-- Operations view for one day: highest expected impact first, with the
-- severity probabilities and the crews the optimiser recommends.
-- Example date: Hurricane Helene's landfall day (2024-09-26). Change as needed.
SELECT
  p.local_date,
  p.state_abbr,
  p.county_name,
  p.fips,
  CAST(p.customers AS BIGINT)                   AS customers,
  CAST(p.expected_ch AS BIGINT)                 AS expected_customer_hours,
  ROUND(p.p_ge3, 3)                             AS p_major_or_worse,
  p.severity_pred                               AS forecast_level,
  ROUND(p.fc_gust_max, 1)                       AS forecast_peak_gust_ms,
  COALESCE(a.crews_model, 0)                    AS recommended_crews,
  p.severity                                    AS actual_level,
  CAST(p.customer_hours AS BIGINT)              AS actual_customer_hours
FROM predictions p
LEFT JOIN allocation_county a ON a.fips = p.fips AND a.local_date = p.local_date
WHERE p.local_date = DATE '2024-09-26'
ORDER BY p.expected_ch DESC
LIMIT 25;
