DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};
CREATE TABLE IF NOT EXISTS {{ params.source }}.{{ params.to_table_name }} AS
SELECT {% for key in params.columns.keys() -%}
            CAST(NULLIF({{ key }}, '') AS {{ params.columns[key] }}) AS {{ key }},
       {% endfor -%}
       CASE WHEN location IN ({% for loc in params.state_locations %}'{{ loc }}'{{ ", " if not loop.last }}{% endfor %})
                 THEN 'state'
            {% for loc in params.msa_location_codes.keys() -%}
            WHEN location = '{{ loc }}' THEN 'msa'
            {% endfor -%}
            {% for loc in params.nation_location_codes.keys() -%}
            WHEN location = '{{ loc }}' THEN 'nation'
            {% endfor -%}
            WHEN location IN ({% for loc in params.misc_locations %}'{{ loc }}'{{ ", " if not loop.last }}{% endfor %})
                 THEN 'misc'
            ELSE '{{ params.fallback_geo_type }}'
       END AS geo_type,
       CASE {% for loc, code in params.msa_location_codes.items() -%}
            WHEN location = '{{ loc }}' THEN '{{ code }}'
            {% endfor -%}
            {% for loc, code in params.nation_location_codes.items() -%}
            WHEN location = '{{ loc }}' THEN '{{ code }}'
            {% endfor -%}
            ELSE LOWER(location)
       END AS geo_value
FROM {{ params.source }}.{{ params.from_table_name }}
