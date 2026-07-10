-- Latest-version truth values for scoring, Wednesday-snapped.
--
-- Python-side .format() placeholder: versioned_schema.
-- mod(DOW + 4, 7) maps Wed→0, Thu→1, …, Tue→6 (PostgreSQL DOW: Sun=0..Sat=6).
SELECT signal AS target,
       time_value::date - mod(EXTRACT(DOW FROM time_value::date)::int + 4, 7) AS target_end_date,
       geo_type,
       geo_value,
       MAX(value) AS true_value
FROM {versioned_schema}.main
WHERE is_deleted = FALSE
  AND report_ts_nominal_end IS NULL
GROUP BY 1, 2, 3, 4
