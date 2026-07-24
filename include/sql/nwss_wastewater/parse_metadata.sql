INSERT INTO {{ params.pipeline_id }}.{{ params.to_table_name }}
    (sample_index, nwss_source, geo_type, geo_value, time_value
    {%- for col in params.columns.keys() if col not in params.unique_cols %}, {{ col }}{% endfor %})
(
    SELECT DISTINCT ON (sample_index, nwss_source, geo_value, time_value)
        sample_index,
        nwss_source,
        '{{ params.geo_type }}' AS geo_type,
        {{ params.geo_col }} AS geo_value,
        time_value
        {%- for col in params.columns.keys() if col not in params.unique_cols %}
        , {{ col }}
        {%- endfor %}
    FROM {{ params.pipeline_id }}.{{ params.from_table_name }}
    ORDER BY sample_index, nwss_source, geo_value, time_value
)
ON CONFLICT ({% for unq in params.unique_cols %}{% if not loop.first %}, {% endif %}{{ unq }}{% endfor %}) DO UPDATE
    SET {% for col in params.columns.keys() if col not in params.unique_cols %}{% if not loop.first %}, {% endif %}{{ col }} = EXCLUDED.{{ col }}{% endfor %};
