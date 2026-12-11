INSERT INTO {{ params.pipeline_id }}.{{ params.long_table_name }} (signal, geo_type, geo_value, fill_method, time_value, delphi_derived, value)
SELECT signal || '{{ params.signal_suffix }}', '{{ params.geo_type }}', geo_value, '{{ params.fill_method }}', time_value, ('{{ params.fill_method }}' <> 'source'), value
FROM {{ params.pipeline_id }}.{{ params.staging_table_name }};
TRUNCATE TABLE {{ params.pipeline_id }}.{{ params.staging_table_name }};
