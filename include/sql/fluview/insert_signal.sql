-- Unpivot one value column of a normalized FluView table into the long table.
--
-- Params:
--   source          schema (== pipeline id, "fluview")
--   from_table_name normalized table
--   to_table_name   long table
--   value_column    the normalized column to publish
--   signal          the published signal name for that column
--   unique_cols     long-table primary-key columns (for ON CONFLICT)
--   where_extra     optional extra SQL predicate (e.g. drop state-level wILI)
--
-- Rows are emitted only where the value, geo, and time are all resolvable.
-- fill_method comes from the source table: 'source' for pulled rows, or the
-- reconstructed-NY fill_method for the ny rows reconstruct_ny.sql adds upstream.

INSERT INTO {{ params.source }}.{{ params.to_table_name }}
    (signal, geo_type, geo_value, fill_method, time_value, value)
SELECT
    '{{ params.signal }}' AS signal,
    geo_type,
    geo_value,
    fill_method,
    time_value,
    {{ params.value_column }} AS value
FROM {{ params.source }}.{{ params.from_table_name }}
WHERE {{ params.value_column }} IS NOT NULL
    AND geo_type IS NOT NULL
    AND geo_value IS NOT NULL
    AND time_value IS NOT NULL
    {% if params.where_extra %}AND {{ params.where_extra }}{% endif %}
ON CONFLICT ({% for unq in params.unique_cols %}{% if not loop.first %}, {% endif %}{{ unq }}{% endfor %}) DO NOTHING;
