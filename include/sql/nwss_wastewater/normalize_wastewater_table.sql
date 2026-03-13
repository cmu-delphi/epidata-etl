DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};
CREATE TABLE IF NOT EXISTS {{ params.source }}.{{ params.to_table_name }} AS
SELECT {% for key in params.columns.keys() -%}
            {% if key in params.signal_columns -%}
                CAST({{ key }} AS DOUBLE PRECISION)
            {% elif params.columns[key].upper() == 'INT' -%}
                SPLIT_PART({{ key }}, '.', 1)::INT AS {{ key }}
            {% elif params.columns[key].upper() != 'TEXT' -%}
                CAST({{ key }} AS {{ params.columns[key] }})
            {% else -%}
                {{ key }}
            {% endif -%}{{ ", " if not loop.last else "" }}
       {% endfor -%}
FROM {{ params.source }}.{{ params.from_table_name }}