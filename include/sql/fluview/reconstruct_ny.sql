-- Reconstruct a full New York ('ny') state row from the CDC-split parts,
-- 'nyc' (New York City) and 'ny_minus_nyc' (rest-of-NY), on the normalized
-- wide table (before the melt to long format).
--
-- Params:
--   source, table_name  the normalized table (schema-qualified via source)
--   fill_method          fill_method to stamp on the reconstructed rows
--   sum_columns          value columns summed straight across nyc + ny_minus_nyc
--   rate_columns         {column: {numerators, denominator, scale}} -- recomputed
--                         as a pooled ratio: scale * SUM(numerators) / SUM(denominator)
--   null_columns         value columns that have no ny value at all (e.g. wILI,
--                         which isn't published at the state level in the first place)
--
-- Both nyc and ny_minus_nyc must have a row for the time_value (HAVING COUNT(*) = 2),
-- and a given column is only reconstructed when both rows have a non-null value for
-- it (the per-column COUNT(...) = 2 guards) -- a partial sum would understate the state.

{%- set value_columns = params.sum_columns + (params.rate_columns.keys() | list) + params.null_columns %}
INSERT INTO {{ params.source }}.{{ params.table_name }}
    (geo_type, geo_value, fill_method, time_value, {{ value_columns | join(', ') }})
SELECT
    'state' AS geo_type,
    'ny' AS geo_value,
    '{{ params.fill_method }}' AS fill_method,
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
