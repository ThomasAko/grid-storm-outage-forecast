-- Does the conclusion hold under other assumptions? Test years, every scenario:
-- model minus wind-rule net value, with the crew budget and cost parameters.
SELECT
  a.scenario_id,
  a.crews                                                       AS crews_per_division_day,
  a.crew_cost                                                   AS crew_cost_usd,
  a.value_per_ch                                                AS value_per_customer_hour,
  a.max_speedup,
  ROUND(m.net_usd / 1e6, 2)                                     AS model_net_musd,
  ROUND(w.net_usd / 1e6, 2)                                     AS wind_rule_net_musd,
  ROUND((m.net_usd - w.net_usd) / 1e6, 2)                       AS model_advantage_musd,
  ROUND(m.pct_of_perfect, 1)                                    AS model_pct_of_perfect
FROM allocation_scenarios a
JOIN allocation_summary m ON m.scenario_id = a.scenario_id AND m.split = 'test' AND m.policy = 'model'
JOIN allocation_summary w ON w.scenario_id = a.scenario_id AND w.split = 'test' AND w.policy = 'wind_rule'
ORDER BY a.crews, a.crew_cost, a.value_per_ch, a.max_speedup;
