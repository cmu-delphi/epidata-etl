-- Route one geo's rows into the long table (cumulative) and the delta table, stamping geo_type and
-- fill_method. A geo that is already the source grain reads from_table straight through as
-- fill_method='source'. Any other geo reads the geomap staging table (fill_method='ave': a child
-- with a NULL or no value is filled with the enrollee-weighted average of the children that reported),
-- which is truncated once both destinations have read it.
--
-- Cumulative counts are rounded, because the enrollee-weighted crosswalk splits each facility's
-- count fractionally across counties, so aggregates come back non-integer. A cumulative aggregate is
-- also withheld for a (signal, date) where an expected child geo didn't report at all, so a season
-- total is never built from an imputed child; delta keeps the ave fill outright. Without a
-- delta_table_name (vaccinations publish cumulative only) only the cumulative rows are routed.
-- A child "reported" if it has a row in from_table, even a NULL one (a missing, non-numeric value).
-- normalize_cases.sql/normalize_vaccines.sql inner-join the raw file, so an absent child has no row.
{% set passthrough = params.geo_res == params.from_code %}
{% set from_table = params.source ~ '.' ~ params.from_table_name %}
{% set staging_table = params.source ~ '.' ~ params.staging_table_name %}
{% set src = from_table if passthrough else staging_table %}
{% set fill_method = 'source' if passthrough else 'ave' %}
{% set pairs = params.crosswalk_table_name ~ '_pairs' %}
INSERT INTO {{ params.source }}.{{ params.long_table_name }} (signal, geo_type, geo_value, fill_method, time_value, value)
SELECT signal, '{{ params.geo_res }}', geo_value, '{{ fill_method }}', time_value, ROUND(value)
FROM {{ src }} s
WHERE signal ~ '_cumulative$'
{%- if not passthrough %}
  AND NOT EXISTS (
      SELECT 1 FROM (
          SELECT d.signal, d.time_value, cw.to_val AS geo_value
          FROM {{ from_table }} d
          JOIN {{ pairs }} cw
            ON d.geo_value = cw.from_val
           AND cw.from_type = '{{ params.from_code }}' AND cw.to_type = '{{ params.geo_res }}'
          WHERE d.signal ~ '_cumulative$'
          GROUP BY d.signal, d.time_value, cw.to_val
          HAVING COUNT(DISTINCT d.geo_value) < (
              SELECT COUNT(DISTINCT from_val) FROM {{ pairs }}
              WHERE from_type = '{{ params.from_code }}' AND to_type = '{{ params.geo_res }}' AND to_val = cw.to_val
          )
      ) incomplete
      WHERE incomplete.signal = s.signal
        AND incomplete.time_value = s.time_value
        AND incomplete.geo_value = s.geo_value
  )
{%- endif %};

{% if params.delta_table_name %}
INSERT INTO {{ params.source }}.{{ params.delta_table_name }} (signal, geo_type, geo_value, fill_method, time_value, value)
SELECT signal, '{{ params.geo_res }}', geo_value, '{{ fill_method }}', time_value, value
FROM {{ src }}
WHERE signal ~ '{{ params.delta_suffix }}$';
{% endif %}
{% if not passthrough %}
TRUNCATE TABLE {{ staging_table }};
{% endif %}
