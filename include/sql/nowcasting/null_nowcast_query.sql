-- As-of snapshot null nowcast for a set of origin dates.
--
-- Python-side .format() placeholders: versioned_schema, versioned_table, dow,
-- date_source (a SQL fragment returning report_ts_nominal_start; may use
-- %(start_date)s and %(end_date)s named bind params), min_horizon and
-- max_horizon (integer week offsets from origin_date, e.g. -8 and 0).
-- No SQL percent operator anywhere; use mod().  target_end_date snaps back
-- to the weekly anchor day {dow} (PostgreSQL DOW: Sun=0..Sat=6).
SELECT target,
       origin_date,
       target_end_date,
       (target_end_date - origin_date) / 7 AS horizon,
       geo_type,
       geo_value,
       value
FROM (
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
) _base
WHERE (target_end_date - origin_date) / 7 BETWEEN {min_horizon} AND {max_horizon}
