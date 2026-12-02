DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};
CREATE TABLE IF NOT EXISTS {{ params.source }}.{{ params.to_table_name }} AS
SELECT {% for key in params.columns.keys() -%}
            {% if key in params.signal_columns -%}
                CASE WHEN {{ key }} = '.' OR {{ key }} = '*' THEN NULL
                ELSE CAST({{ key }} AS {{ params.columns[key] }}) END AS {{ key }},
            {% elif key == params.time_column -%}
                CAST({{ key }} AS {{ params.columns[key] }}) AS time_value,
            {% elif params.columns[key].upper() == 'INT' -%}
                SPLIT_PART({{ key }}, '.', 1)::INT AS {{ key }},
            {% else -%}
                CAST({{ key }} AS {{ params.columns[key] }}) AS {{ key }},
            {% endif -%}
       {% endfor -%}
       {% for key in params.suppressed_flag_columns -%}
                COALESCE({{ key }} = '*', FALSE) AS {{ key }}_suppressed, -- '*' = censored, '.' = missing
       {% endfor -%}
                CASE WHEN Level LIKE 'Region%' THEN 'hhs'
                     WHEN Level = 'State' THEN 'state'
                     WHEN Level = 'National' THEN 'nation'
                END AS geo_type,
                CASE WHEN Level LIKE 'Region%' Then split_part(Level, 'Region ', 2)
                     WHEN Level = 'State' THEN lower(State)
                     WHEN Level = 'National' THEN 'us'
                END AS geo_value
FROM {{ params.source }}.{{ params.from_table_name }}
-- Keep one row per (geo, pathogen, week). Smoothing and the joins downstream need this.
-- No signal is published per subtype.
WHERE Subtype IS NULL OR Subtype = 'Combined Type'
