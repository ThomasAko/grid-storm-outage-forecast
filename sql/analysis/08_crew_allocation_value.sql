-- The business answer: net value of allocating a limited crew pool with the
-- model versus the wind rule (threshold tuned on validation), versus county
-- history, and versus perfect foresight. Default scenario (id 0); dollar
-- figures rest on ILLUSTRATIVE cost assumptions (see allocation_scenarios).
SELECT
  s.split,
  s.policy,
  s.wind_threshold                                  AS wind_threshold_ms,
  s.crews_used                                      AS crew_days_used,
  CAST(s.avoided_ch AS BIGINT)                      AS customer_hours_avoided,
  ROUND(s.cost_usd / 1e6, 2)                        AS crew_cost_musd,
  ROUND(s.net_usd / 1e6, 2)                         AS net_value_musd,
  ROUND(s.pct_of_perfect, 1)                        AS pct_of_perfect_foresight
FROM allocation_summary s
WHERE s.scenario_id = 0
ORDER BY s.split DESC, s.net_usd DESC;
