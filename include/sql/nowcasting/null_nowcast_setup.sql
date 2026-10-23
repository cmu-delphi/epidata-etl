-- Materialise the as-of snapshot data needed for null nowcast scoring.
-- Creates three tables consumed by score_null_nowcast.sql.
-- Tables are dropped and recreated each run so re-runs are idempotent.
--
-- Jinja variables: schema, versioned_schema, versioned_table,
--                  dow (PostgreSQL DOW int, Sun=0..Sat=6),
--                  start_date, end_date (date strings, inclusive),
--                  lookback_days (int — limits target_end_date lookback per origin date),
--                  fill_method_filter (an "AND fill_method IN (...)" clause, or empty).

DROP TABLE IF EXISTS {{ schema }}.origin_dates_tmp;
CREATE TABLE {{ schema }}.origin_dates_tmp AS
SELECT DISTINCT report_ts_nominal_start
FROM {{ versioned_schema }}.metadata_{{ versioned_table }}_all_versions
WHERE report_ts_nominal_start BETWEEN '{{ start_date }}'::date AND '{{ end_date }}'::date;

DROP TABLE IF EXISTS {{ schema }}.as_of_data_tmp;
CREATE TABLE {{ schema }}.as_of_data_tmp AS
SELECT v.signal AS target,
       r.report_ts_nominal_start::date AS origin_date,
       v.time_value::date
           - mod(EXTRACT(DOW FROM v.time_value::date)::int - {{ dow }} + 7, 7) AS target_end_date,
       v.geo_type,
       v.geo_value,
       MAX(v.value) AS value
FROM {{ versioned_schema }}.{{ versioned_table }} v
JOIN {{ schema }}.origin_dates_tmp r
  ON v.report_ts_nominal_start <= r.report_ts_nominal_start
 AND (v.report_ts_nominal_end IS NULL OR v.report_ts_nominal_end > r.report_ts_nominal_start)
WHERE v.is_deleted = FALSE
  {{ fill_method_filter }}
  AND v.time_value::date - mod(EXTRACT(DOW FROM v.time_value::date)::int - {{ dow }} + 7, 7)
      >= (r.report_ts_nominal_start::date
          - mod(EXTRACT(DOW FROM r.report_ts_nominal_start::date)::int - {{ dow }} + 7, 7))
         - INTERVAL '{{ lookback_days }} days'
GROUP BY v.signal,
         r.report_ts_nominal_start,
         v.time_value::date - mod(EXTRACT(DOW FROM v.time_value::date)::int - {{ dow }} + 7, 7),
         v.geo_type,
         v.geo_value;

DROP TABLE IF EXISTS {{ schema }}.most_recent_tmp;
CREATE TABLE {{ schema }}.most_recent_tmp AS
SELECT DISTINCT ON (target, origin_date, geo_type, geo_value)
    target, origin_date, geo_type, geo_value, value
FROM {{ schema }}.as_of_data_tmp
ORDER BY target, origin_date, geo_type, geo_value, target_end_date DESC;
