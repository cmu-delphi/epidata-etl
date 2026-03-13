INSERT INTO {{ params.pipeline_id }}.{{ params.to_table_name }}
(
    SELECT '{{ params.source_type }}_{{ params.signal }}' AS signal
          , source AS source
          , major_lab_method AS major_lab_method
          , '{{ params.geo_type }}' AS geo_type
          , {{ params.geo_col }} AS geo_value
          , 'source' AS fill_method
          , CAST({{ params.time_col }} AS DATE) AS time_value
          , CAST({{ params.signal }} AS DOUBLE PRECISION) AS val
          , pcr_target_units AS pcr_target_units
    FROM {{ params.pipeline_id }}.{{ params.from_table_name }}
    WHERE {{ params.signal }} IS NOT NULL
)
ON CONFLICT ({% for unq in params.unique_cols %}{% if not loop.first %}, {% endif %}{{ unq }}{% endfor %}) DO NOTHING;