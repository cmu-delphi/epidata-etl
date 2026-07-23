-- Rejoins N independently-smoothed value-column tables (e.g. from N calls to
-- smooth_long_table.sql, one per column of an originally wide table) back
-- into a single wide row per key_cols.
--
-- Each source table gets its own bounds/trimming from smooth_long_table (see
-- that macro's docstring) rather than one shared scaffold across columns, so
-- their real-data ranges can genuinely differ. The driving key set here is
-- therefore the UNION of all of them, not any single column's -- a column
-- missing on a given key combination for reasons genuine to its own data
-- comes back NULL there, rather than one column's range silently gating
-- another's.

{%- set key_cols = params.key_cols -%}
{%- set tables = params.tables %}

DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};

CREATE TABLE {{ params.source }}.{{ params.to_table_name }} AS
WITH keys AS (
    {% for col, table_name in tables.items() -%}
    SELECT {{ key_cols | join(', ') }} FROM {{ params.source }}.{{ table_name }}
    {% if not loop.last %}UNION{% endif %}
    {% endfor -%}
)
SELECT
    {% for kc in key_cols -%}
    k.{{ kc }},
    {% endfor -%}
    {% for col, table_name in tables.items() -%}
    {{ col }}_t.{{ col }}{{ "" if loop.last else "," }}
    {% endfor %}
FROM keys k
{% for col, table_name in tables.items() -%}
LEFT JOIN {{ params.source }}.{{ table_name }} AS {{ col }}_t
    ON {% for kc in key_cols -%}{{ col }}_t.{{ kc }} = k.{{ kc }}{{ " AND " if not loop.last else "" }}{% endfor %}
{% endfor -%}
;
