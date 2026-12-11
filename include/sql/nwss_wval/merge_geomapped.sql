INSERT INTO {{ params.pipeline_id }}.{{ params.long_table_name }} (signal, geo_type, geo_value, time_value, delphi_derived, value)
SELECT signal || '{{ params.signal_suffix }}', '{{ params.geo_type }}', geo_value, time_value, TRUE, value  -- geomapped, so derived
FROM {{ params.pipeline_id }}.{{ params.staging_table_name }};
TRUNCATE TABLE {{ params.pipeline_id }}.{{ params.staging_table_name }};
