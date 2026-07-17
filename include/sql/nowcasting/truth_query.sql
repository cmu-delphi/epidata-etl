-- Latest-version truth values for scoring, snapped back to the weekly anchor
-- day of week ({dow}, PostgreSQL DOW: Sun=0..Sat=6).
--
-- Python-side .format() placeholders: versioned_schema, versioned_table, dow.
-- mod(DOW - {dow} + 7, 7) is the days since the most recent anchor day, so
-- subtracting it snaps each date back to that anchor (a no-op on the anchor).
SELECT signal AS target,
       time_value::date - mod(EXTRACT(DOW FROM time_value::date)::int - {dow} + 7, 7) AS target_end_date,
       geo_type,
       geo_value,
       MAX(value) AS true_value
FROM {versioned_schema}.{versioned_table}
WHERE is_deleted = FALSE
  AND report_ts_nominal_end IS NULL
GROUP BY 1, 2, 3, 4
