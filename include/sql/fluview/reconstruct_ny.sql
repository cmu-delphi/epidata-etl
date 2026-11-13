-- Insert a full New York ('ny') row per week into the normalized table, built
-- from 'nyc' and 'ny_minus_nyc'. See dags/delphi_fluview/README.md
-- ("reconstruct_ny").
--
-- Params:
--   source, table_name  the normalized table
--   fill_method          stamped on the ny rows
--   sum_columns          summed across the two parts
--   rate_columns         {column: {numerators, denominator, scale}}, recomputed as
--                        scale * SUM(numerators) / SUM(denominator)
--   null_columns         left NULL for ny
--
-- A week needs both parts (HAVING COUNT(*) = 2); a column is filled only when both
-- parts have a value (COUNT(col) = 2); a rate also needs SUM(denominator) > 0.

{%- set value_columns = params.sum_columns + (params.rate_columns.keys() | list) + params.null_columns %}
INSERT INTO {{ params.source }}.{{ params.table_name }}
    (geo_type, geo_value, fill_method, delphi_derived, time_value, {{ value_columns | join(', ') }})
SELECT
    'state' AS geo_type,
    'ny' AS geo_value,
    '{{ params.fill_method }}' AS fill_method,
    ('{{ params.fill_method }}' <> 'source') AS delphi_derived,
    time_value,
    {% for c in value_columns -%}
    {%- if c in params.sum_columns -%}
    CASE WHEN COUNT({{ c }}) = 2 THEN SUM({{ c }}) END AS {{ c }}
    {%- elif c in params.rate_columns -%}
    {%- set r = params.rate_columns[c] -%}
    CASE WHEN {% for n in r.numerators %}COUNT({{ n }}) = 2 AND {% endfor %}COUNT({{ r.denominator }}) = 2 AND SUM({{ r.denominator }}) > 0
         THEN {{ r.scale }} * ({% for n in r.numerators %}SUM({{ n }}){{ ' + ' if not loop.last }}{% endfor %}) / SUM({{ r.denominator }})
    END AS {{ c }}
    {%- else -%}
    NULL::double precision AS {{ c }}
    {%- endif -%}
    {{ "," if not loop.last }}
    {% endfor %}
FROM {{ params.source }}.{{ params.table_name }}
WHERE geo_type = 'state'
    AND geo_value IN ('nyc', 'ny_minus_nyc')
GROUP BY time_value
HAVING COUNT(*) = 2;
