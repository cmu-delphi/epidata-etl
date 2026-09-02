-- Melt one normalized FluView sheet straight into its long table, replacing
-- the staging long table outright (CREATE TABLE AS, no separate create step).
--
-- Params:
--   source          schema (== pipeline id, "fluview")
--   from_table_name normalized wide table (including any reconstructed ny rows)
--   to_table_name   long table this sheet publishes from
--   signals         {raw_column: {signal, exclude_geo_types?}} -- exclude_geo_types
--                   nulls the column out for those geo types before melting (used to
--                   drop state-level weighted ILI: state values aren't comparable,
--                   so we don't publish or fall back to unweighted)
--
-- Rows are emitted only where the melted value, geo, and time are all resolvable.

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
