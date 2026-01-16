DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};
CREATE TABLE {{ params.source }}.{{ params.to_table_name }} AS
-- Use numerator and denominator (`total_encounters`) to calculate percent
-- positiviity, sample size, and standard error.
SELECT
    state,
    county,
    zip,
    reference_date,
    {% for value_col in params.value_cols -%}
        SUM(COALESCE({{ value_col }}, 0)) AS {{ value_col }},
    {% endfor -%}
    encountergroup
FROM {{ params.source }}.{{ params.from_table_name }}
;