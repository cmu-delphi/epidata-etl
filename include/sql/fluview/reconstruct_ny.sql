-- Reconstruct a full New York ('ny') state row from the CDC-split parts,
-- 'nyc' (New York City) and 'ny_minus_nyc' (rest-of-NY), reading back from the long table
-- after the per-sheet inserts have populated the nyc/ny_minus_nyc rows.
--
-- Two modes:
--   mode='sum'  : straight sum of count signals. Params: sum_signals (list).
--   mode='rate' : pooled ratio for one rate signal. Params: signal,
--                 numerators (list), denominator, scale.
--
-- Both require nyc AND ny_minus_nyc to contribute (n_geo = 2); a partial combine would
-- understate the state, so those cells are skipped.
--
-- Common params: source, to_table_name (the long table), unique_cols, fill_method.

{% if params.mode == 'sum' -%}
INSERT INTO {{ params.source }}.{{ params.to_table_name }}
    (signal, geo_type, geo_value, fill_method, time_value, value)
SELECT
    signal,
    'state' AS geo_type,
    'ny' AS geo_value,
    '{{ params.fill_method }}' AS fill_method,
    time_value,
    SUM(value) AS value
FROM {{ params.source }}.{{ params.to_table_name }}
WHERE geo_type = 'state'
    AND geo_value IN ('nyc', 'ny_minus_nyc')
    AND signal IN ({% for s in params.sum_signals %}{% if not loop.first %}, {% endif %}'{{ s }}'{% endfor %})
GROUP BY signal, time_value
HAVING COUNT(DISTINCT geo_value) = 2
ON CONFLICT ({% for unq in params.unique_cols %}{% if not loop.first %}, {% endif %}{{ unq }}{% endfor %}) DO NOTHING;

{%- else -%}
INSERT INTO {{ params.source }}.{{ params.to_table_name }}
    (signal, geo_type, geo_value, fill_method, time_value, value)
SELECT
    '{{ params.signal }}' AS signal,
    'state' AS geo_type,
    'ny' AS geo_value,
    '{{ params.fill_method }}' AS fill_method,
    time_value,
    {{ params.scale }} * numerator / denominator AS value
FROM (
    SELECT
        time_value,
        SUM(value) FILTER (
            WHERE signal IN ({% for s in params.numerators %}{% if not loop.first %}, {% endif %}'{{ s }}'{% endfor %})
        ) AS numerator,
        SUM(value) FILTER (WHERE signal = '{{ params.denominator }}') AS denominator,
        COUNT(DISTINCT geo_value) AS n_geo
    FROM {{ params.source }}.{{ params.to_table_name }}
    WHERE geo_type = 'state'
        AND geo_value IN ('nyc', 'ny_minus_nyc')
        AND signal IN (
            {%- for s in params.numerators %}'{{ s }}', {% endfor -%}
            '{{ params.denominator }}'
        )
    GROUP BY time_value
) s
WHERE n_geo = 2
    AND numerator IS NOT NULL
    AND denominator > 0
ON CONFLICT ({% for unq in params.unique_cols %}{% if not loop.first %}, {% endif %}{{ unq }}{% endfor %}) DO NOTHING;
{%- endif %}
