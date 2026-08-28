-- Materialise the as-of snapshot data needed for null nowcast scoring.
-- Creates three tables consumed by score_null_nowcast.sql.
-- Tables are dropped and recreated each run so re-runs are idempotent.
--
-- Jinja variables: schema, versioned_schema, versioned_table,
--                  dow (PostgreSQL DOW int, Sun=0..Sat=6),
--                  snap_to_dow (bool — True for weekly signals, False for daily),
--                  lookback_days (int — limits target_end_date lookback per origin date).
--
-- Requires {{ schema }}.prediction_origin_dates_tmp and {{ schema }}.prediction_geo_types_tmp
-- to exist (created by score_evaluation.py).

DROP TABLE IF EXISTS {{ schema }}.origin_dates_tmp;
CREATE TABLE {{ schema }}.origin_dates_tmp AS
SELECT MIN(report_ts_nominal_start) AS report_ts_nominal_start
FROM {{ versioned_schema }}.metadata_{{ versioned_table }}_all_versions
WHERE report_ts_nominal_start::date IN (
    SELECT origin_date FROM {{ schema }}.prediction_origin_dates_tmp
)
GROUP BY report_ts_nominal_start::date;

DROP TABLE IF EXISTS {{ schema }}.as_of_data_tmp;
CREATE TABLE {{ schema }}.as_of_data_tmp AS
SELECT v.signal AS target,
       r.report_ts_nominal_start::date AS origin_date,
       {% if snap_to_dow %}
       v.time_value::date
           - mod(EXTRACT(DOW FROM v.time_value::date)::int - {{ dow }} + 7, 7)
       {% else %}
       v.time_value::date
       {% endif %}
           AS target_end_date,
       v.geo_type,
       v.geo_value,
       MAX(v.value) AS value
FROM {{ versioned_schema }}.{{ versioned_table }} v
JOIN {{ schema }}.origin_dates_tmp r
  ON v.report_ts_nominal_start <= r.report_ts_nominal_start
 AND (v.report_ts_nominal_end IS NULL OR v.report_ts_nominal_end > r.report_ts_nominal_start)
WHERE v.is_deleted = FALSE
  AND v.geo_type IN (SELECT geo_type FROM {{ schema }}.prediction_geo_types_tmp)
  AND {% if snap_to_dow %}
      v.time_value::date - mod(EXTRACT(DOW FROM v.time_value::date)::int - {{ dow }} + 7, 7)
      >= (r.report_ts_nominal_start::date
          - mod(EXTRACT(DOW FROM r.report_ts_nominal_start::date)::int - {{ dow }} + 7, 7))
      {% else %}
      v.time_value::date >= r.report_ts_nominal_start::date
      {% endif %}
         - INTERVAL '{{ lookback_days }} days'
GROUP BY v.signal,
         r.report_ts_nominal_start,
         {% if snap_to_dow %}
         v.time_value::date - mod(EXTRACT(DOW FROM v.time_value::date)::int - {{ dow }} + 7, 7),
         {% else %}
         v.time_value::date,
         {% endif %}
         v.geo_type,
         v.geo_value;

DROP TABLE IF EXISTS {{ schema }}.most_recent_tmp;
CREATE TABLE {{ schema }}.most_recent_tmp AS
SELECT DISTINCT ON (target, origin_date, geo_type, geo_value)
    target, origin_date, geo_type, geo_value, value
FROM {{ schema }}.as_of_data_tmp
ORDER BY target, origin_date, geo_type, geo_value, target_end_date DESC;
