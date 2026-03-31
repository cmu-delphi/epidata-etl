INSERT INTO {{ params.pipeline_id }}.{{ params.to_table_name }}
    (signal, nwss_source, geo_type, geo_value, fill_method, time_value, value, sample_index)
(
    SELECT '{{ params.source_type }}_{{ params.signal }}' AS signal
          , source AS nwss_source
          , '{{ params.geo_type }}' AS geo_type
          , {{ params.geo_col }} AS geo_value
          , 'source' AS fill_method
          , CAST({{ params.time_col }} AS DATE) AS time_value
          , CAST({{ params.signal }} AS DOUBLE PRECISION) AS value
          , sample_index AS sample_index
    FROM {{ params.pipeline_id }}.{{ params.from_table_name }}
    WHERE {{ params.signal }} IS NOT NULL
);
