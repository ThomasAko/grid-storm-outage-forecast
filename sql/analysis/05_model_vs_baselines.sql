-- Held-out test years: the model against the two rules of thumb.
-- PR-AUC per severity level (higher is better; events are rare, so PR-AUC
-- is the honest measure) and the share of all customer-hours that fall in
-- the top 1% of county-days as ranked by each method.
SELECT
  model,
  ROUND(MAX(CASE WHEN metric = 'ge1_areaUnderPR' THEN value END), 3)   AS pr_auc_minor_plus,
  ROUND(MAX(CASE WHEN metric = 'ge2_areaUnderPR' THEN value END), 3)   AS pr_auc_moderate_plus,
  ROUND(MAX(CASE WHEN metric = 'ge3_areaUnderPR' THEN value END), 3)   AS pr_auc_major_plus,
  ROUND(MAX(CASE WHEN metric = 'ge4_areaUnderPR' THEN value END), 3)   AS pr_auc_severe,
  ROUND(100 * MAX(CASE WHEN metric = 'ch_share_top1pct' THEN value END), 1) AS pct_customer_hours_in_top_1pct
FROM model_metrics
WHERE split = 'test' AND model IN ('gbt', 'wind_rule', 'climatology')
GROUP BY model
ORDER BY pr_auc_major_plus DESC;
