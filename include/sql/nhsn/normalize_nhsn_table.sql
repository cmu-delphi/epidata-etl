DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};

-- Cast to appropriate types and rename columns.
CREATE TABLE {{ params.source }}.{{ params.to_table_name }} AS
SELECT
{% for col_name, col_type, new_col_name in params.schema_map -%}
CAST({{ col_name }} AS {{ col_type }}) AS {{ new_col_name }}{{ ", " if not loop.last else "" }}
{% endfor -%}
FROM {{ params.source }}.{{ params.from_table_name }};

-- Lower case.
UPDATE {{ params.source }}.{{ params.to_table_name }}
SET geo_value = LOWER(geo_value);

-- Normalize to Saturday (ISO week Mon–Sun, Saturday = Monday + 5 days).
UPDATE {{ params.source }}.{{ params.to_table_name }}
SET time_value = DATE_TRUNC('week', time_value)::DATE + 5;