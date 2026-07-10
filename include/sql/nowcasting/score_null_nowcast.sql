-- Compute null (as-of snapshot) nowcast scores into {schema}.null_scores.
--
-- Python-side .format() placeholders: schema, truth_table (pre-materialized
-- table with columns target, target_end_date, geo_type, geo_value, true_value),
-- and null_nowcast_query (a SQL fragment returning target, origin_date,
-- target_end_date, geo_type, geo_value, value; may use %(start_date)s and
-- %(end_date)s named bind params).  No SQL percent operator anywhere; use mod().
--
-- null_wis = AE of the as-of snapshot (point nowcast, so WIS = AE).
INSERT INTO {schema}.null_scores
    (target, origin_date, target_end_date, geo_type, geo_value, null_wis)
WITH null_forecast AS (
{null_nowcast_query}
)
SELECT nf.target,
       nf.origin_date,
       nf.target_end_date,
       nf.geo_type,
       nf.geo_value,
       ABS(tt.true_value - nf.value) AS null_wis
FROM null_forecast nf
JOIN {truth_table} tt
  ON tt.target          = nf.target
 AND tt.target_end_date = nf.target_end_date
 AND tt.geo_type        = nf.geo_type
 AND tt.geo_value       = nf.geo_value
ON CONFLICT (target, origin_date, target_end_date, geo_type, geo_value)
DO UPDATE SET null_wis  = EXCLUDED.null_wis,
              scored_at = now();
