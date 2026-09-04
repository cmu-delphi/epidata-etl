DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};
CREATE TABLE IF NOT EXISTS {{ params.source }}.{{ params.to_table_name }} AS
SELECT {% for key in params.columns.keys() -%}
            CAST(NULLIF({{ key }}, '') AS {{ params.columns[key] }}) AS {{ key }},
       {% endfor -%}
       CASE WHEN location IN ({% for loc in params.state_locations %}'{{ loc }}'{{ ", " if not loop.last }}{% endfor %})
            THEN 'state'
            ELSE '{{ params.non_state_geo_type }}'
       END AS geo_type,
       LOWER(location) AS geo_value
FROM {{ params.source }}.{{ params.from_table_name }}
