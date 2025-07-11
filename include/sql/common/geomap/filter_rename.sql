-- just return the
DROP TABLE IF EXISTS {{ params.to_table_name }};

CREATE TABLE {{ params.to_table_name }} AS
SELECT
    {{ params.other_keys }},
    {{ params.out_geo_value }} as geo_value,
    {% for data_col, to_col in params.column_rename -%}
      {% if not loop.last -%}
        {{ data_col }} AS {{ to_col }},
      {% else -%}
        {{ data_col }} AS {{ to_col }}
      {% endif -%}
    {% endfor -%}
FROM {{ params.from_table_name }} dt
WHERE {{ params.filter }};
