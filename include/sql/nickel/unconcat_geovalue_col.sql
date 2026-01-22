DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};
CREATE TABLE {{ params.source }}.{{ params.to_table_name }} AS
SELECT
    {{ params.source }}.{{ params.from_table_name }}.*,
{% for geo_col in params.geo_cols -%}
    split_part(geo_value, ',', {{ loop.index }}) as {{ geo_col }} {{"" if loop.last else "," }}
{% endfor -%}
FROM {{ params.source }}.{{ params.from_table_name }};

ALTER TABLE {{ params.source }}.{{ params.to_table_name }} DROP COLUMN IF EXISTS geo_value;