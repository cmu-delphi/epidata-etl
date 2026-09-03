-- Insert num_tests / num_positive / raw_pct_positive for one (geo_res, age_label)
-- combo, from an already zip->geo_res-mapped counts table (see geomap_operator.run_geomap).
-- Jeffreys-corrected proportion (ported from quartz_covidtest's data_tools.raw_positive_prop):
--   p = 100 * (positive + 0.5) / (tests + 1)
-- suppressed entirely (no row emitted) when tests < MIN_OBS.
INSERT INTO {{ params.pipeline_id }}.{{ params.long_table_name }} (signal, geo_type, geo_value, fill_method, time_value, value)
SELECT '{{ params.tests_signal }}', '{{ params.geo_res }}', geo_value, 'source', time_value, num_tests_{{ params.age_label }}
FROM {{ params.pipeline_id }}.{{ params.from_table_name }}
WHERE num_tests_{{ params.age_label }} IS NOT NULL
ON CONFLICT (signal, geo_type, geo_value, fill_method, time_value) DO NOTHING;

INSERT INTO {{ params.pipeline_id }}.{{ params.long_table_name }} (signal, geo_type, geo_value, fill_method, time_value, value)
SELECT '{{ params.positive_signal }}', '{{ params.geo_res }}', geo_value, 'source', time_value, num_positive_{{ params.age_label }}
FROM {{ params.pipeline_id }}.{{ params.from_table_name }}
WHERE num_positive_{{ params.age_label }} IS NOT NULL
ON CONFLICT (signal, geo_type, geo_value, fill_method, time_value) DO NOTHING;

INSERT INTO {{ params.pipeline_id }}.{{ params.long_table_name }} (signal, geo_type, geo_value, fill_method, time_value, value)
SELECT '{{ params.pct_signal }}', '{{ params.geo_res }}', geo_value, 'source', time_value,
       100.0 * (num_positive_{{ params.age_label }} + 0.5) / (num_tests_{{ params.age_label }} + 1)
FROM {{ params.pipeline_id }}.{{ params.from_table_name }}
WHERE num_tests_{{ params.age_label }} IS NOT NULL AND num_tests_{{ params.age_label }} >= {{ params.min_obs }}
ON CONFLICT (signal, geo_type, geo_value, fill_method, time_value) DO NOTHING;
