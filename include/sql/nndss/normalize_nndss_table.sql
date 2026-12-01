-- Normalize the raw NNDSS table to one row per (reporting_area, signal, time_value).
--
-- - Drops the region rollups (location2 set) and the excluded locations.
-- - Converts MMWR year and week to a YYYYWW integer.
-- - An empty m1 with the flag '-' ("no reported cases") is a true zero.
--   An empty m1 with any other flag (U, N, NN, NP) is missing; geomapping fills it.
-- - "New York" excludes New York City, which NNDSS reports as its own
--   jurisdiction, so the two are summed into New York. The sum uses the parts
--   that are present, and is missing only if both parts are missing.
-- - Jurisdiction names are spelled as in the crosswalk. The source writes them
--   in upper case for 2022-2024 and in title case after that, and the geomap
--   join is case-sensitive.
--
-- Jinja parameters:
--   source, from_table_name, to_table_name, excluded_locations
--   crosswalk_table_name -- gives the state_name spellings
--   has_flag -- the raw table has the m1_flag column

DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};

CREATE TABLE {{ params.source }}.{{ params.to_table_name }} AS
WITH state_names AS (
    SELECT geo_val AS state_name
    FROM {{ params.crosswalk_table_name }}_geo_pop
    WHERE geo_type = 'state_name'
),
jurisdictions AS (
    SELECT
        COALESCE(state_names.state_name, raw_table.states) AS reporting_area,
        raw_table.label AS signal,
        CAST(CONCAT(CAST(raw_table.year AS TEXT), LPAD(CAST(raw_table.week AS TEXT), 2, '0')) AS INTEGER) AS time_value,
        CASE
            WHEN raw_table.m1 IS NOT NULL THEN CAST(raw_table.m1 AS NUMERIC)
            {% if params.has_flag -%}
            WHEN raw_table.m1_flag = '-' THEN 0
            {% endif -%}
        END AS cases
    FROM {{ params.source }}.{{ params.from_table_name }} raw_table
    LEFT JOIN state_names
        ON LOWER(state_names.state_name) = CASE
            WHEN LOWER(raw_table.states) = 'new york city' THEN 'new york'
            ELSE LOWER(raw_table.states)
        END
    WHERE raw_table.location2 IS NULL
      AND LOWER(raw_table.states) NOT IN {{ params.excluded_locations }}
      AND raw_table.year IS NOT NULL
      AND raw_table.week IS NOT NULL
)
SELECT reporting_area, signal, time_value, SUM(cases) AS cases
FROM jurisdictions
GROUP BY reporting_area, signal, time_value
HAVING COUNT(cases) > 0;
