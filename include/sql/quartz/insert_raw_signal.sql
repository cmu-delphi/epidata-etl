-- Insert num_tests / num_positive / raw_pct_positive for one geo_res, across
-- every age_group at once (age_group is a row-level column already present
-- in the geomapped input table -- see aggregate_by_zip.sql -- not a signal-
-- name suffix, so one INSERT here covers all 7 age groups instead of 7
-- separate runs). From an already zip->geo_res-mapped counts table (see
-- geomap_operator.run_geomap).
-- Jeffreys-corrected proportion (ported from quartz_covidtest's data_tools.raw_positive_prop):
--   p = 100 * (positive + 0.5) / (tests + 1)
-- suppressed entirely (no row emitted) when tests < MIN_OBS.
INSERT INTO {{ params.pipeline_id }}.{{ params.long_table_name }} (signal, geo_type, geo_value, age_group, fill_method, time_value, value)
SELECT '{{ params.tests_signal }}', '{{ params.geo_res }}', geo_value, age_group, 'source', time_value, num_tests
FROM {{ params.pipeline_id }}.{{ params.from_table_name }}
WHERE num_tests IS NOT NULL
ON CONFLICT (signal, geo_type, geo_value, age_group, fill_method, time_value) DO NOTHING;

INSERT INTO {{ params.pipeline_id }}.{{ params.long_table_name }} (signal, geo_type, geo_value, age_group, fill_method, time_value, value)
SELECT '{{ params.positive_signal }}', '{{ params.geo_res }}', geo_value, age_group, 'source', time_value, num_positive
FROM {{ params.pipeline_id }}.{{ params.from_table_name }}
WHERE num_positive IS NOT NULL
ON CONFLICT (signal, geo_type, geo_value, age_group, fill_method, time_value) DO NOTHING;

INSERT INTO {{ params.pipeline_id }}.{{ params.long_table_name }} (signal, geo_type, geo_value, age_group, fill_method, time_value, value)
SELECT '{{ params.pct_signal }}', '{{ params.geo_res }}', geo_value, age_group, 'source', time_value,
       100.0 * (num_positive + 0.5) / (num_tests + 1)
FROM {{ params.pipeline_id }}.{{ params.from_table_name }}
WHERE num_tests IS NOT NULL AND num_tests >= {{ params.min_obs }}
ON CONFLICT (signal, geo_type, geo_value, age_group, fill_method, time_value) DO NOTHING;
