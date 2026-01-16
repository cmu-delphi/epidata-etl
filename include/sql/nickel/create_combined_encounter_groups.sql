DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};
CREATE TABLE {{ params.source }}.{{ params.to_table_name }} AS
-- Assign broader encounter labels to the incoming encounter types. We want to
-- separate them into inpatient and outpatient encounters.
WITH with_encouter_groups AS (
	SELECT
		*,
		CASE
		{% for key, value in params.encountertype_map.items() %}
		WHEN encountertype = '{{ key }}' THEN '{{ value }}'
		{% endfor %}
		ELSE 'drop'
		END AS encountergroup
	FROM {{ params.source }}.{{ params.from_table_name }}
	-- TODO: test code!!!
	WHERE
		reference_date > '2025-01-01'::DATE
)
-- Sum incoming encounter types across new encounter labels.
SELECT
	state,
	county,
	zip,
	reference_date,
	{% for value_col in params.value_cols -%}
		SUM(COALESCE({{ value_col }}, 0)) AS {{ value_col }},
	{% endfor -%}
	encountergroup as encountertype
FROM with_encouter_groups
GROUP BY
	state,
	county,
	zip,
	reference_date,
	encountergroup
;