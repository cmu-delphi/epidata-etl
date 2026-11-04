-- As-of snapshot null nowcast for a set of origin dates.
--
-- For each (report_time, reference_time, geo) in the horizon window, the
-- null nowcast value is the as-of snapshot for that exact reference_time if
-- it exists; otherwise {missing_fill} is used.  Use 0 for the zero null
-- baseline, or mr.value to forward-fill from the most recently available date.
--
-- Python-side .format() placeholders: versioned_schema, versioned_table, dow,
-- date_source (a SQL fragment returning report_ts_nominal_start; may use
-- %(start_date)s and %(end_date)s named bind params), min_horizon and
-- max_horizon (integer week offsets from report_time, e.g. -8 and 0),
-- missing_fill (SQL expression: 0 or mr.value).
-- No SQL percent operator anywhere; use mod().  reference_time snaps back
-- to the weekly anchor day {dow} (PostgreSQL DOW: Sun=0..Sat=6).
-- report_time need not be on the anchor DOW; the snap handles non-anchor
-- report dates (e.g. holiday-delayed releases).
WITH as_of_data AS (
    SELECT v.signal,
           r.report_ts_nominal_start::date AS report_time,
           v.time_value::date - mod(EXTRACT(DOW FROM v.time_value::date)::int - {dow} + 7, 7) AS reference_time,
           v.geo_type,
           v.geo_value,
           MAX(v.value) AS value
    FROM {versioned_schema}.{versioned_table} v
    JOIN (
        {date_source}
    ) r ON v.report_ts_nominal_start <= r.report_ts_nominal_start
       AND (v.report_ts_nominal_end IS NULL OR v.report_ts_nominal_end > r.report_ts_nominal_start)
    WHERE v.is_deleted = FALSE
    GROUP BY v.signal, r.report_ts_nominal_start,
             v.time_value::date - mod(EXTRACT(DOW FROM v.time_value::date)::int - {dow} + 7, 7),
             v.geo_type, v.geo_value
),
most_recent AS (
    -- Most recently available value per (signal, report_time, geo) for forward-fill
    SELECT DISTINCT ON (signal, report_time, geo_type, geo_value)
        signal, report_time, geo_type, geo_value, value
    FROM as_of_data
    ORDER BY signal, report_time, geo_type, geo_value, reference_time DESC
)
SELECT mr.signal,
       mr.report_time,
       mr.report_time + (gs.h * 7)
           - mod(EXTRACT(DOW FROM (mr.report_time + (gs.h * 7)))::int - {dow} + 7, 7) AS reference_time,
       gs.h                                                   AS horizon,
       mr.geo_type,
       mr.geo_value,
       COALESCE(ad.value, {missing_fill})                    AS value
FROM most_recent mr
CROSS JOIN generate_series({min_horizon}, {max_horizon}) gs(h)
LEFT JOIN as_of_data ad
    ON  ad.signal          = mr.signal
    AND ad.report_time     = mr.report_time
    AND ad.geo_type        = mr.geo_type
    AND ad.geo_value       = mr.geo_value
    AND ad.reference_time = mr.report_time + (gs.h * 7)
        - mod(EXTRACT(DOW FROM (mr.report_time + (gs.h * 7)))::int - {dow} + 7, 7)
