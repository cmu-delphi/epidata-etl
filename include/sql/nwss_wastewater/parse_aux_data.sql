INSERT INTO {{ params.pipeline_id }}.{{ params.to_table_name }}
    (nwss_source, geo_value, time_value, sample_index, pcr_target
    {%- for col in params.value_columns.keys() %}, {{ col }}{% endfor %})
(
    SELECT source AS nwss_source
          , {{ params.geo_col }} AS geo_value
          , CAST({{ params.time_col }} AS DATE) AS time_value
          , sample_index
          , pcr_target
          {%- for col, col_type in params.value_columns.items() %}
          , CAST({{ col }} AS {{ col_type }})
          {%- endfor %}
    FROM {{ params.pipeline_id }}.{{ params.from_table_name }}
);
