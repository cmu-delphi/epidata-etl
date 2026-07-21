-- Score one prediction table against a pre-materialized truth table, into the
-- prediction table's companion score table.
--
-- Python-side .format() placeholders: schema, table (the prediction table),
-- score_table (its companion, named table + "_scores"), and truth_table
-- (a table or temp table with columns target, target_end_date, geo_type,
-- geo_value, true_value — created once per session before the scoring loop).
-- Because this statement is executed with named bind parameters, no part of it
-- may contain the SQL percent operator; use mod() for modulo.
--
-- WIS is computed as the mean of 2x the pinball loss over all stored
-- quantile levels, the standard quantile-based approximation.
-- l1_calibration is the mean absolute deviation of empirical coverage from
-- the nominal quantile level.
INSERT INTO {schema}.{score_table}
    (target, origin_date, target_end_date, horizon, geo_type, geo_value, wis, ae_median, l1_calibration, log_wis)
WITH quantiles AS (
    SELECT origin_date,
           target_end_date,
           horizon,
           geo_type,
           geo_value,
           target,
           output_type_id::double precision AS quantile_level,
           value
    FROM {schema}.{table}
    WHERE output_type = 'quantile'
      AND origin_date BETWEEN %(start_date)s AND %(end_date)s
)
SELECT qq.target,
       qq.origin_date,
       qq.target_end_date,
       qq.horizon,
       qq.geo_type,
       qq.geo_value,
       AVG(2 * CASE WHEN tt.true_value >= qq.value
                    THEN qq.quantile_level * (tt.true_value - qq.value)
                    ELSE (1 - qq.quantile_level) * (qq.value - tt.true_value)
               END) AS wis,
       MAX(ABS(tt.true_value - qq.value)) FILTER (WHERE qq.quantile_level = 0.5) AS ae_median,
       AVG(ABS(qq.quantile_level - CASE WHEN tt.true_value <= qq.value THEN 1.0 ELSE 0.0 END)) AS l1_calibration,
       AVG(2 * CASE WHEN ln(tt.true_value + 1) >= ln(qq.value + 1)
                    THEN qq.quantile_level * (ln(tt.true_value + 1) - ln(qq.value + 1))
                    ELSE (1 - qq.quantile_level) * (ln(qq.value + 1) - ln(tt.true_value + 1))
               END) AS log_wis
FROM quantiles qq
JOIN {truth_table} tt
  ON tt.target         = qq.target
 AND tt.target_end_date = qq.target_end_date
 AND tt.geo_type       = qq.geo_type
 AND tt.geo_value      = qq.geo_value
GROUP BY qq.target, qq.origin_date, qq.target_end_date, qq.horizon, qq.geo_type, qq.geo_value
ON CONFLICT (target, origin_date, target_end_date, geo_type, geo_value)
DO UPDATE SET wis            = EXCLUDED.wis,
              ae_median      = EXCLUDED.ae_median,
              l1_calibration = EXCLUDED.l1_calibration,
              log_wis        = EXCLUDED.log_wis,
              horizon        = EXCLUDED.horizon,
              scored_at      = now();
