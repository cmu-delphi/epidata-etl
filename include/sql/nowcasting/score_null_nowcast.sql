-- Score the null (as-of snapshot) nowcast into {{ schema }}.{{ null_table }}.
-- Requires temp tables created by null_nowcast_setup.sql.
--
-- Jinja variables: schema, null_table, truth_table,
--                  dow (PostgreSQL DOW int),
--                  start_date, end_date (date strings, inclusive),
--                  min_horizon, max_horizon (ints),
--                  missing_fill (SQL expression: either 0 or mr.value).
--
-- Only the rows in the scoring window are replaced, so the table keeps the
-- scores of earlier windows, the same as the model score tables.

DELETE FROM {{ schema }}.{{ null_table }}
WHERE report_time BETWEEN '{{ start_date }}'::date AND '{{ end_date }}'::date;

INSERT INTO {{ schema }}.{{ null_table }}
    (signal, report_time, reference_time, horizon, geo_type, geo_value, null_wis, null_log_wis, null_data_available)
WITH null_forecast AS (
    SELECT mr.signal,
           mr.report_time,
           mr.report_time + (gs.h * 7)
               - mod(EXTRACT(DOW FROM (mr.report_time + (gs.h * 7)))::int - {{ dow }} + 7, 7) AS reference_time,
           gs.h AS horizon,
           mr.geo_type,
           mr.geo_value,
           COALESCE(ad.value, {{ missing_fill }}) AS value,
           (ad.value IS NOT NULL)                 AS data_available
    FROM {{ schema }}.most_recent_tmp mr
    CROSS JOIN generate_series({{ min_horizon }}, {{ max_horizon }}) gs(h)
    LEFT JOIN {{ schema }}.as_of_data_tmp ad
        ON  ad.signal          = mr.signal
        AND ad.report_time     = mr.report_time
        AND ad.geo_type        = mr.geo_type
        AND ad.geo_value       = mr.geo_value
        AND ad.reference_time = mr.report_time + (gs.h * 7)
            - mod(EXTRACT(DOW FROM (mr.report_time + (gs.h * 7)))::int - {{ dow }} + 7, 7)
)
SELECT nf.signal,
       nf.report_time,
       nf.reference_time,
       nf.horizon,
       nf.geo_type,
       nf.geo_value,
       ABS(tt.true_value - nf.value)                  AS null_wis,
       ABS(ln(tt.true_value + 1) - ln(nf.value + 1)) AS null_log_wis,
       nf.data_available                              AS null_data_available
FROM null_forecast nf
JOIN {{ truth_table }} tt
  ON  tt.signal          = nf.signal
  AND tt.reference_time = nf.reference_time
  AND tt.geo_type        = nf.geo_type
  AND tt.geo_value       = nf.geo_value;
