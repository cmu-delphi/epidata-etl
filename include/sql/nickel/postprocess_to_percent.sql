DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};
CREATE TABLE {{ params.source }}.{{ params.to_table_name }} AS
-- Percent of encounters, with no interval. Each interval is a function of the
-- denominator, and the nickel denominator is not public.
-- See dags/delphi_nickel/docs/README.md § No confidence intervals.
SELECT
    signal,
    geo_type,
    geo_value,
    age_group,
    fill_method,
    time_value,
    -- DP noise can push a low-volume proportion outside [0, 1].
    LEAST(GREATEST({{ params.value_col }} / {{ params.reference_col }}, 0), 1) * 100.0 as value
FROM {{ params.source }}.{{ params.from_table_name }}
WHERE {{ params.reference_col }} > 0
    AND (
        geo_type IN {{ params.keep_geos }}
        {% if params.keep_specific_keys -%}
        -- IN (VALUES ...) is a hash lookup.
        OR (geo_type, geo_value, signal, age_group) IN (VALUES
            {% for keep_geo_type, keep_geo_value, keep_signal, keep_age_group in params.keep_specific_keys -%}
            ('{{ keep_geo_type }}', '{{ keep_geo_value }}', '{{ keep_signal }}', '{{ keep_age_group }}'){{ "," if not loop.last }}
            {% endfor %}
        )
        {%- endif %}
    );
