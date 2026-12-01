-- Normalize the raw NNDSS table to one row per (reporting_area, signal, time_value).
--
-- - Drops the region rollups (location2 set) and the excluded locations.
-- - Converts MMWR year and week to a YYYYWW integer.
-- - An empty m1 with the flag '-' ("no reported cases") is a true zero.
--   An empty m1 with any other flag (U, N, NN, NP) is missing; geomapping fills it.
-- - "New York" excludes New York City, which NNDSS reports as its own
--   jurisdiction, so the two are summed into New York. The sum uses the parts
--   that are present, and is missing only if both parts are missing.
--
-- Jinja parameters:
--   source, from_table_name, to_table_name, excluded_locations
--   has_flag -- the raw table has the m1_flag column

DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};

CREATE TABLE {{ params.source }}.{{ params.to_table_name }} AS
WITH jurisdictions AS (
    SELECT
        CASE WHEN LOWER(states) = 'new york city' THEN 'New York' ELSE states END AS reporting_area,
        label AS signal,
        CAST(CONCAT(CAST(year AS TEXT), LPAD(CAST(week AS TEXT), 2, '0')) AS INTEGER) AS time_value,
        CASE
            WHEN m1 IS NOT NULL THEN CAST(m1 AS NUMERIC)
            {% if params.has_flag -%}
            WHEN m1_flag = '-' THEN 0
            {% endif -%}
        END AS cases
    FROM {{ params.source }}.{{ params.from_table_name }}
    WHERE location2 IS NULL
      AND LOWER(states) NOT IN {{ params.excluded_locations }}
      AND year IS NOT NULL
      AND week IS NOT NULL
)
SELECT reporting_area, signal, time_value, SUM(cases) AS cases
FROM jurisdictions
GROUP BY reporting_area, signal, time_value
HAVING COUNT(cases) > 0;
