-- Test years: predicted vs actual severity level (county-days).
-- 0 none, 1 minor (>=1k customers out), 2 moderate (>=5k), 3 major (>=25k), 4 severe (>=100k).
SELECT
  actual,
  SUM(CASE WHEN predicted = 0 THEN county_days ELSE 0 END) AS pred_0_none,
  SUM(CASE WHEN predicted = 1 THEN county_days ELSE 0 END) AS pred_1_minor,
  SUM(CASE WHEN predicted = 2 THEN county_days ELSE 0 END) AS pred_2_moderate,
  SUM(CASE WHEN predicted = 3 THEN county_days ELSE 0 END) AS pred_3_major,
  SUM(CASE WHEN predicted = 4 THEN county_days ELSE 0 END) AS pred_4_severe
FROM severity_confusion
GROUP BY actual
ORDER BY actual;
