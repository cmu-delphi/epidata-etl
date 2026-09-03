-- One row per (zip5, time_value, age_group), with num_tests/num_positive.
-- age_group is a real row dimension (one UNION ALL block per entry in
-- params.age_groups) rather than a set of wide per-age columns -- matches
-- pophive/nickel's shape (age_group as its own column in the long/
-- versioned table; see constants.py::LONG_TABLE_PRIMARY_KEYS). This is the
-- last zip-resolution stage before geomapping -- see
-- geomap_operator.run_geomap for the zip -> geo step.
DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};
CREATE TABLE IF NOT EXISTS {{ params.source }}.{{ params.to_table_name }} AS
{% for label, condition in params.age_groups %}
SELECT
    time_value,
    zip5 AS geo_value,
    '{{ label }}' AS age_group,
    SUM(CASE WHEN is_valid_test THEN 1 ELSE 0 END) AS num_tests,
    SUM(CASE WHEN is_positive THEN 1 ELSE 0 END) AS num_positive
FROM {{ params.source }}.{{ params.from_table_name }}
WHERE time_value IS NOT NULL AND zip5 ~ '^[0-9]{5}$' AND ({{ condition }})
GROUP BY time_value, zip5
{{ "UNION ALL" if not loop.last }}
{% endfor %}
