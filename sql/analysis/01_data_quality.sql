-- How much raw EAGLE-I data each cleaning step removed, per year.
SELECT
  year,
  rows_raw,
  rows_raw - rows_valid                           AS removed_unparseable_or_negative,
  rows_valid - rows_dedup                         AS removed_duplicates,
  rows_implausible                                AS removed_impossible_counts,
  rows_unknown_county                             AS removed_unknown_county,
  ROUND(100.0 * (rows_raw - rows_dedup + rows_implausible + rows_unknown_county) / NULLIF(rows_raw, 0), 3) AS pct_removed
FROM data_quality
ORDER BY year;
