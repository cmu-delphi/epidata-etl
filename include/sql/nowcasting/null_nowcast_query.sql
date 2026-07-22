-- As-of snapshot null nowcast for a set of origin dates, with forward-fill
-- for target dates where data has not yet been released.
--
-- For each (origin_date, target_end_date, geo) in the horizon window, the
-- null nowcast value is the as-of snapshot for that exact target_end_date if
-- it exists; otherwise the most recently available reference date's value is
-- forward-filled.  This handles the horizon-0 case where the current week has
-- not been released yet.
--
-- Python-side .format() placeholders: versioned_schema, versioned_table, dow,
-- date_source (a SQL fragment returning report_ts_nominal_start; may use
-- %(start_date)s and %(end_date)s named bind params), min_horizon and
-- max_horizon (integer week offsets from origin_date, e.g. -8 and 0).
-- No SQL percent operator anywhere; use mod().  target_end_date snaps back
-- to the weekly anchor day {dow} (PostgreSQL DOW: Sun=0..Sat=6).
-- origin_date must already be on the anchor DOW so that origin_date + h*7
-- also lands on the anchor.
WITH as_of_data AS (
    SELECT v.signal AS target,
           r.report_ts_nominal_start::date AS origin_date,
           v.time_value::date - mod(EXTRACT(DOW FROM v.time_value::date)::int - {dow} + 7, 7) AS target_end_date,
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
    -- Most recently available value per (target, origin_date, geo) for forward-fill
    SELECT DISTINCT ON (target, origin_date, geo_type, geo_value)
        target, origin_date, geo_type, geo_value, value
    FROM as_of_data
    ORDER BY target, origin_date, geo_type, geo_value, target_end_date DESC
)
SELECT mr.target,
       mr.origin_date,
       mr.origin_date + (gs.h * 7)                          AS target_end_date,
       gs.h                                                   AS horizon,
       mr.geo_type,
       mr.geo_value,
       COALESCE(ad.value, mr.value)                          AS value
FROM most_recent mr
CROSS JOIN generate_series({min_horizon}, {max_horizon}) gs(h)
LEFT JOIN as_of_data ad
    ON  ad.target          = mr.target
    AND ad.origin_date     = mr.origin_date
    AND ad.geo_type        = mr.geo_type
    AND ad.geo_value       = mr.geo_value
    AND ad.target_end_date = mr.origin_date + (gs.h * 7)
