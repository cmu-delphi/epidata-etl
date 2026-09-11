DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};

-- Cast to appropriate types and rename columns.
CREATE TABLE {{ params.source }}.{{ params.to_table_name }} AS
SELECT
{% set src_cols = params.column_map | map(attribute=0) | list -%}
{% for src, pg_type, target in params.column_map -%}
CAST({{ src }} AS {{ pg_type }}) AS {{ target }}{{ "," if not loop.last or ('numinptbeds' in src_cols and 'numinptbedsocc' in src_cols) else "" }}
{% endfor -%}
{% if 'numinptbeds' in src_cols and 'numinptbedsocc' in src_cols -%}
-- derived signals:
CAST(numinptbedsocc AS DOUBLE PRECISION) / NULLIF(CAST(numinptbeds AS DOUBLE PRECISION), 0) AS inpatient_beds_occupied_pct_ew
{% endif -%}
FROM {{ params.source }}.{{ params.from_table_name }};

-- Lower case.
UPDATE {{ params.source }}.{{ params.to_table_name }}
SET geo_value = LOWER(geo_value);

-- Normalize to Saturday (ISO week Mon–Sun, Saturday = Monday + 5 days).
UPDATE {{ params.source }}.{{ params.to_table_name }}
SET time_value = DATE_TRUNC('week', time_value)::DATE + 5;
