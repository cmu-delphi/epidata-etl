-- One row per (zip5, time_value, age_group), with num_tests/num_positive.
-- age_group is a real row dimension (one UNION ALL block per entry in
-- params.age_groups) rather than a set of wide per-age columns -- matches
-- pophive/nickel's shape (age_group as its own column in the long/
-- versioned table; see constants.py::LONG_TABLE_PRIMARY_KEYS). This is the
-- last zip-resolution stage before geomapping -- see
-- geomap_operator.run_geomap for the zip -> geo step.
--
-- Sourced from the persistent raw_records table (constants.py::RAW_RECORDS_TABLE),
-- filtered to this run's own affected dates (params.affected_dates -- every
-- TestDate this run's own drop touched, from get_affected_dates), NOT from a
-- per-run staging table scoped to just this drop's own rows. This is the
-- accumulation fix itself: since raw_records holds every record ever seen
-- for a date across every drop that's ever touched it, this SUM is additive
-- across drops for free -- there's no merge/accumulate logic to write,
-- summing a bigger pile of the same kind of thing is inherently additive
-- (see docs/raw_accumulation_proposal.md for why this mirrors
-- covidcast-indicators' own aggregation, which has the same property for the
-- same reason).
DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};
CREATE TABLE IF NOT EXISTS {{ params.source }}.{{ params.to_table_name }} AS
{% for label, condition in params.age_groups %}
SELECT
    time_value,
    zip5 AS geo_value,
    '{{ label }}' AS age_group,
    SUM(CASE WHEN is_valid_test THEN 1 ELSE 0 END) AS num_tests,
    SUM(CASE WHEN is_positive THEN 1 ELSE 0 END) AS num_positive
FROM {{ params.source }}.{{ params.raw_records_table }}
WHERE assay = '{{ params.assay }}'
  AND time_value IN ({% for d in params.affected_dates %}'{{ d }}'{{ ", " if not loop.last }}{% endfor %})
  AND zip5 ~ '^[0-9]{5}$' AND ({{ condition }})
GROUP BY time_value, zip5
{{ "UNION ALL" if not loop.last }}
{% endfor %}
