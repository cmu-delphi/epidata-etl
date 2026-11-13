-- Route one geo's rows out of the geomap staging tables built by va_geomapping, stamping geo_type
-- and fill_method, then truncate them. A geo that is already the source grain reads from_table
-- straight through as fill_method='source'.
--
-- * Cumulative counts go to the long table as the sum of the children, fill_method='source',
--   rounded because the enrollee-weighted crosswalk splits each facility's count fractionally
--   across counties. A total is published only when every child the crosswalk maps into the geo
--   has a value for that (signal, date), so it is never a partial sum.
-- * The rate input (named for its rate, see temporal_derivatives.sql), ave-filled (fill_method='ave'),
--   goes to the rate-input table: rate_and_ci.sql reads it from there, after smoothing for cases.
{% set passthrough = params.geo_res == params.from_code %}
{% set from_table = params.source ~ '.' ~ params.from_table_name %}
{% set staging_table = params.source ~ '.' ~ params.staging_table_name %}
{% set cumulative_staging_table = params.source ~ '.' ~ params.cumulative_staging_table_name %}
{% set pairs_filter = "cw.from_type = '" ~ params.from_code ~ "' AND cw.to_type = '" ~ params.geo_res ~ "'" %}
INSERT INTO {{ params.source }}.{{ params.long_table_name }} (signal, geo_type, geo_value, fill_method, delphi_derived, time_value, value)
{%- if not passthrough %}
-- Completeness is counted once as a set: a correlated NOT EXISTS re-ran the join per staged row,
-- which with enable_nestloop off took minutes at msa.
WITH expected AS (
    SELECT cw.to_val AS geo_value, COUNT(*) AS n
    FROM {{ params.crosswalk_table_name }}_pairs cw
    WHERE {{ pairs_filter }}
    GROUP BY cw.to_val
),
reported AS (
    SELECT d.signal, d.time_value, cw.to_val AS geo_value, COUNT(*) AS n
    FROM {{ from_table }} d
    JOIN {{ params.crosswalk_table_name }}_pairs cw ON cw.from_val = d.geo_value AND {{ pairs_filter }}
    WHERE d.signal ~ '_cumulative$' AND d.value IS NOT NULL
    GROUP BY d.signal, d.time_value, cw.to_val
)
{%- endif %}
SELECT s.signal, '{{ params.geo_res }}', s.geo_value, 'source', FALSE, s.time_value, ROUND(s.value)
FROM {{ from_table if passthrough else cumulative_staging_table }} s
{%- if not passthrough %}
JOIN reported r ON r.signal = s.signal AND r.time_value = s.time_value AND r.geo_value = s.geo_value
JOIN expected e ON e.geo_value = s.geo_value AND e.n = r.n
{%- endif %}
WHERE s.signal ~ '_cumulative$';

INSERT INTO {{ params.source }}.{{ params.rate_input_table_name }} (signal, geo_type, geo_value, fill_method, delphi_derived, time_value, value)
SELECT signal, '{{ params.geo_res }}', geo_value,
       '{{ 'source' if passthrough else 'ave' }}', {{ 'FALSE' if passthrough else 'TRUE' }}, time_value, value
FROM {{ from_table if passthrough else staging_table }}
WHERE signal !~ '_cumulative$';
{% if not passthrough %}
TRUNCATE TABLE {{ cumulative_staging_table }}, {{ staging_table }};
{% endif %}
