-- Sanity check against history: the worst days nationally should line up with
-- known storms (e.g. Hurricane Ida Aug 2021, Ian Sep 2022, Beryl Jul 2024,
-- Helene Sep 2024, Milton Oct 2024).
SELECT
  local_date,
  SUM(CASE WHEN severity >= 2 THEN 1 ELSE 0 END)   AS counties_moderate_or_worse,
  SUM(CASE WHEN severity >= 4 THEN 1 ELSE 0 END)   AS counties_severe,
  CAST(SUM(peak_out) AS BIGINT)                    AS sum_of_county_peaks,
  CAST(SUM(customer_hours) AS BIGINT)              AS customer_hours
FROM features
GROUP BY local_date
ORDER BY customer_hours DESC
LIMIT 20;
