-- One row per (zip5, time_value), with num_tests_{age}/num_positive_{age} for
-- every age group ("total" included). This is the last zip-resolution stage
-- before geomapping -- see geomap_operator.run_geomap for the zip -> geo step.
DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};
CREATE TABLE IF NOT EXISTS {{ params.source }}.{{ params.to_table_name }} AS
SELECT
    time_value,
    zip5 AS geo_value,
    {% for label, condition in params.age_groups -%}
    SUM(CASE WHEN ({{ condition }}) AND is_valid_test THEN 1 ELSE 0 END) AS num_tests_{{ label }},
    SUM(CASE WHEN ({{ condition }}) AND is_positive THEN 1 ELSE 0 END) AS num_positive_{{ label }}{{ "," if not loop.last }}
    {% endfor %}
FROM {{ params.source }}.{{ params.from_table_name }}
WHERE time_value IS NOT NULL AND zip5 ~ '^[0-9]{5}$'
GROUP BY time_value, zip5
