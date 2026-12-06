-- Named-storm case studies (out of sample: storms in training years are
-- scored by a model retrained without that year).
SELECT
  event,
  MAX(model_source)                                                                        AS model_source,
  CAST(MAX(CASE WHEN grp = 'actual' AND metric = 'customer_hours' THEN value END) AS BIGINT)            AS actual_customer_hours,
  CAST(MAX(CASE WHEN grp = 'model' AND metric = 'customer_hours_predicted' THEN value END) AS BIGINT)   AS predicted_customer_hours,
  MAX(CASE WHEN grp = 'model' AND metric = 'top20_counties_hit' THEN value END)            AS top20_hit_model,
  MAX(CASE WHEN grp = 'wind_rule' AND metric = 'top20_counties_hit' THEN value END)        AS top20_hit_wind_rule,
  MAX(CASE WHEN grp = 'actual' AND metric = 'major_county_days' THEN value END)            AS major_county_days,
  MAX(CASE WHEN grp = 'model' AND metric = 'major_county_days_level2plus' THEN value END)  AS major_days_forecast_moderate_plus,
  ROUND(MAX(CASE WHEN grp = 'model' AND metric = 'net_usd' THEN value END) / 1e6, 2)       AS model_net_musd,
  ROUND(MAX(CASE WHEN grp = 'wind_rule' AND metric = 'net_usd' THEN value END) / 1e6, 2)   AS wind_rule_net_musd,
  ROUND(MAX(CASE WHEN grp = 'perfect' AND metric = 'net_usd' THEN value END) / 1e6, 2)     AS perfect_net_musd
FROM event_summary e
GROUP BY event
ORDER BY event;
