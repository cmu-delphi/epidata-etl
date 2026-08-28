-- Latest-version truth values for scoring.
-- When snap_to_dow=True (weekly signals), target_end_date is snapped back to
-- the weekly anchor {dow} (PostgreSQL DOW: Sun=0..Sat=6) so it matches the
-- anchor the models stamp their predictions with.
-- When snap_to_dow=False (daily signals), time_value is used as-is.
--
-- Python-side .format() placeholders: versioned_schema, versioned_table,
--   dow, target_end_date_expr.
SELECT signal AS target,
       {target_end_date_expr} AS target_end_date,
       geo_type,
       geo_value,
       MAX(value) AS true_value
FROM {versioned_schema}.{versioned_table}
WHERE is_deleted = FALSE
  AND report_ts_nominal_end IS NULL
GROUP BY 1, 2, 3, 4
