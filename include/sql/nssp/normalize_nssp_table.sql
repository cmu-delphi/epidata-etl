-- Normalize the raw NSSP table: type-cast, clean, and pivot to long format.
-- The output is a long table with (time_value, county, geography, fips,
-- hsa_nci_id, signal, value) — ready for geomapping.

DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};

CREATE TABLE {{ params.source }}.{{ params.to_table_name }} AS
WITH
-- Step 1: Type-cast from strings.
casted AS (
    SELECT
    {% for col in params.text_columns -%}
        {{ col }},
    {% endfor -%}
    {% for col, col_type in params.convert_columns -%}
        CAST(
            CASE WHEN {{ col }} ~ '.*[a-z,A-S,U-Z]{2,}.*' THEN NULL ELSE {{ col }} END AS {{ col_type }}
        ) AS {{ col }}{{ "," if not loop.last else "" }}
    {% endfor -%}
    FROM {{ params.source }}.{{ params.from_table_name }}
),
{% if params.includes_buildnumber -%}
-- Step 2: Filter to latest buildnumber.
buildfiltered AS (
    SELECT * FROM casted
    WHERE buildnumber = (SELECT max(buildnumber) FROM casted)
),
{% endif -%}
-- Step 3: Fix FIPS codes, apply Wyoming NaN, filter all-null rows.
cleaned AS (
    SELECT
    {% for col in params.text_columns -%}
        {% if col == 'fips' -%}
        LPAD(REPLACE(fips, ',', ''), 5, '0') AS fips,
        {% else -%}
        {{ col }},
        {% endif -%}
    {% endfor -%}
    {% for col, col_type in params.convert_columns -%}
        {% if col in params.raw_value_columns -%}
        CASE WHEN {{ col }} = 0 AND geography = 'Wyoming' THEN double precision 'NaN' ELSE {{ col }} END AS {{ col }}{{ "," if not loop.last else "" }}
        {% else -%}
        {{ col }}{{ "," if not loop.last else "" }}
        {% endif -%}
    {% endfor -%}
    FROM {% if params.includes_buildnumber %}buildfiltered{% else %}casted{% endif %}
    WHERE NOT (
        {% for key in params.raw_value_columns -%}
            {{ key }} IS NULL {{ "AND " if not loop.last else "" }}
        {% endfor -%}
    )
)
-- Step 4: Pivot signal columns to long format.
SELECT
    {{ params.date_column }} AS time_value,
    county, geography, fips, hsa_nci_id,
    v.signal, v.value
FROM cleaned
CROSS JOIN LATERAL (VALUES
    {% for old_name, new_name in params.signal_rename_pairs -%}
    ('{{ new_name }}', {{ old_name }}){{ "," if not loop.last else "" }}
    {% endfor -%}
) AS v(signal, value)
;

-- Indexes for geomapping joins.
CREATE INDEX ON {{ params.source }}.{{ params.to_table_name }} (county, geography);
CREATE INDEX ON {{ params.source }}.{{ params.to_table_name }} (county, fips);
ANALYZE {{ params.source }}.{{ params.to_table_name }};
