DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};

-- Cast to appropriate types and rename columns.
CREATE TABLE {{ params.source }}.{{ params.to_table_name }} AS
SELECT
{% for src, pg_type, target in params.column_map -%}
CAST({{ src }} AS {{ pg_type }}) AS {{ target }}{{ "," if not loop.last else "" }}
{% endfor -%}
-- create transformed signals:
CAST(numinptbedsocc / NULLIF(numinptbeds, 0) AS DOUBLE PRECISION) AS inpatient_beds_occupied_pct_ew,
FROM {{ params.source }}.{{ params.from_table_name }};

-- Lower case.
UPDATE {{ params.source }}.{{ params.to_table_name }}
SET geo_value = LOWER(geo_value);

-- Normalize to Saturday (ISO week Mon–Sun, Saturday = Monday + 5 days).
UPDATE {{ params.source }}.{{ params.to_table_name }}
SET time_value = DATE_TRUNC('week', time_value)::DATE + 5;
