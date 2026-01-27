DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};
CREATE TABLE {{ params.source }}.{{ params.to_table_name }} AS
SELECT
    {{ params.source }}.{{ params.from_table_name }}.*,
{% for geo_col in params.geo_cols -%}
	-- SPLIT_PART() could return NULLs as strings. Make sure they are converted
	-- back to true NULLs for consistent data handling.
    NULL_IF(SPLIT_PART(geo_value, ',', {{ loop.index }}), NULL) as {{ geo_col }} {{"" if loop.last else "," }}
{% endfor -%}
FROM {{ params.source }}.{{ params.from_table_name }};

ALTER TABLE {{ params.source }}.{{ params.to_table_name }} DROP COLUMN IF EXISTS geo_value;