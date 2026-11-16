-- Materialise the as-of snapshot data needed for null nowcast scoring.
-- Creates three tables consumed by score_null_nowcast.sql, and replaces the
-- rows of data_latency in the window (see null_score_ddl.sql).
-- Tables are dropped and recreated each run so re-runs are idempotent.
--
-- Jinja variables: schema, versioned_schema, versioned_table,
--                  dow (PostgreSQL DOW int, Sun=0..Sat=6),
--                  start_date, end_date (date strings, inclusive),
--                  lookback_days (int — limits reference_time lookback per origin date),
--                  fill_method_filter (an "AND fill_method IN (...)" clause, or empty),
--                  geo_type_filter (an "AND v.geo_type IN (...)" clause for the geo types
--                  that the models predict, from score_evaluation.value_filter),
--                  signal_filter (the same for the signals that the models predict).
-- Do not put semicolons in comments: score_evaluation.py splits this file on them.

DROP TABLE IF EXISTS {{ schema }}.report_times_tmp;
CREATE TABLE {{ schema }}.report_times_tmp AS
SELECT DISTINCT report_ts_nominal_start
FROM {{ versioned_schema }}.metadata_{{ versioned_table }}_all_versions
WHERE report_ts_nominal_start BETWEEN '{{ start_date }}'::date AND '{{ end_date }}'::date;

DROP TABLE IF EXISTS {{ schema }}.as_of_data_tmp;
CREATE TABLE {{ schema }}.as_of_data_tmp AS
SELECT v.signal,
       r.report_ts_nominal_start::date AS report_time,
       v.time_value::date
           - mod(EXTRACT(DOW FROM v.time_value::date)::int - {{ dow }} + 7, 7) AS reference_time,
       v.geo_type,
       v.geo_value,
       MAX(v.value) AS value
FROM {{ versioned_schema }}.{{ versioned_table }} v
JOIN {{ schema }}.report_times_tmp r
  ON v.report_ts_nominal_start <= r.report_ts_nominal_start
 AND (v.report_ts_nominal_end IS NULL OR v.report_ts_nominal_end > r.report_ts_nominal_start)
WHERE v.is_deleted = FALSE
  {{ fill_method_filter }}
  {{ geo_type_filter }}
  {{ signal_filter }}
  AND v.time_value::date - mod(EXTRACT(DOW FROM v.time_value::date)::int - {{ dow }} + 7, 7)
      >= (r.report_ts_nominal_start::date
          - mod(EXTRACT(DOW FROM r.report_ts_nominal_start::date)::int - {{ dow }} + 7, 7))
         - INTERVAL '{{ lookback_days }} days'
GROUP BY v.signal,
         r.report_ts_nominal_start,
         v.time_value::date - mod(EXTRACT(DOW FROM v.time_value::date)::int - {{ dow }} + 7, 7),
         v.geo_type,
         v.geo_value;

-- The latest reference time with a value. The source can publish a row
-- without a value, which the fill-forward null skips.
DROP TABLE IF EXISTS {{ schema }}.most_recent_tmp;
CREATE TABLE {{ schema }}.most_recent_tmp AS
SELECT DISTINCT ON (signal, report_time, geo_type, geo_value)
    signal, report_time, geo_type, geo_value, value
FROM {{ schema }}.as_of_data_tmp
WHERE value IS NOT NULL
ORDER BY signal, report_time, geo_type, geo_value, reference_time DESC;

DELETE FROM {{ schema }}.data_latency
WHERE dow = {{ dow }}
  AND report_time BETWEEN '{{ start_date }}'::date AND '{{ end_date }}'::date;

INSERT INTO {{ schema }}.data_latency
    (dow, signal, report_time, geo_type, geo_value, latest_reference_time)
SELECT {{ dow }}, signal, report_time, geo_type, geo_value,
       MAX(reference_time) FILTER (WHERE value IS NOT NULL)
FROM {{ schema }}.as_of_data_tmp
GROUP BY signal, report_time, geo_type, geo_value;
