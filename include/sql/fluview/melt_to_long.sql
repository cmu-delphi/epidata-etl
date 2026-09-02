-- Melt one sheet's normalized table into its long table (CREATE TABLE AS).
-- See dags/delphi_fluview/README.md ("melt_to_long").
--
-- Params:
--   source          schema (== pipeline id, "fluview")
--   from_table_name normalized table, including reconstructed ny rows
--   to_table_name   long table
--   signals         {raw_column: {signal, exclude_geo_types?}}; exclude_geo_types
--                   nulls the column for those geo types before melting (drops
--                   state-level weighted ILI)
--
-- Rows with a NULL value, geo or time are dropped.

DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};
CREATE TABLE {{ params.source }}.{{ params.to_table_name }} AS
SELECT m.signal, geo_type, geo_value, fill_method, time_value, m.value
FROM {{ params.source }}.{{ params.from_table_name }}
CROSS JOIN LATERAL (
    VALUES
        {% for col, spec in params.signals.items() -%}
        ('{{ spec.signal }}', {% if spec.exclude_geo_types -%}
        CASE WHEN geo_type IN ({% for g in spec.exclude_geo_types %}'{{ g }}'{{ ", " if not loop.last }}{% endfor %}) THEN NULL ELSE {{ col }} END
        {%- else -%}
        {{ col }}
        {%- endif %}){{ "," if not loop.last }}
        {% endfor -%}
) AS m(signal, value)
WHERE m.value IS NOT NULL AND geo_type IS NOT NULL AND geo_value IS NOT NULL AND time_value IS NOT NULL;
