-- Normalizes the raw NCHS mortality load table into a wide state/nation table:
-- keeps only weekly rows, casts per schema_map, folds New York City into New
-- York, and maps full state names to covidcast geo codes via the crosswalk.
--
-- The fold relies on SQL SUM() being NULL only when every input is NULL,
-- which matches the legacy NaN-preserving NY+NYC aggregation. Legacy parity
-- note: the fold sums ALL metrics, including deaths_percent_of_expected, so
-- NY's percent-of-expected is NY% + NYC%.
--
-- Params:
--   source, from_table_name, to_table_name -- input and output tables.
--   schema_map -- (source_col, pg_type, target_col) for the metric columns.
--   crosswalk_table_name -- resolved geomap crosswalk (for state_name -> state).

DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};

CREATE TABLE {{ params.source }}.{{ params.to_table_name }} AS
WITH weekly AS (
    SELECT
        -- week_ending_date is the MMWR Saturday; kept verbatim (Saturday-ness
        -- is enforced by the tripwire at the end of this file). Do not snap
        -- with ISO DATE_TRUNC('week'): a Sunday input would silently shift
        -- into the previous MMWR week.
        CAST(week_ending_date AS DATE) AS time_value,
        CASE WHEN state = 'New York City' THEN 'New York' ELSE state END AS state_name,
        {% for col_name, col_type, new_col_name in params.schema_map -%}
        CAST({{ col_name }} AS {{ col_type }}) AS {{ new_col_name }}{{ ", " if not loop.last else "" }}
        {% endfor -%}
    FROM {{ params.source }}.{{ params.from_table_name }}
    WHERE "group" = 'By Week'
)
-- Only the relabeled NY+NYC pair has two rows per group; everything else
-- passes through the SUM unchanged.
SELECT
    weekly.time_value,
    CASE WHEN weekly.state_name = 'United States' THEN 'nation' ELSE 'state' END AS geo_type,
    CASE WHEN weekly.state_name = 'United States' THEN 'us' ELSE LOWER(crosswalk.to_val) END AS geo_value,
    {% for col_name, col_type, new_col_name in params.schema_map -%}
    SUM(weekly.{{ new_col_name }}) AS {{ new_col_name }}{{ ", " if not loop.last else "" }}
    {% endfor -%}
FROM weekly
LEFT JOIN (
    SELECT DISTINCT from_val, to_val
    FROM {{ params.crosswalk_table_name }}_pairs
    WHERE from_type = 'state_name' AND to_type = 'state'
) crosswalk
ON weekly.state_name = crosswalk.from_val
-- Jurisdictions the crosswalk doesn't know are dropped (legacy behavior:
-- unmapped names got a NaN geo_id and never reached the export).
WHERE weekly.state_name = 'United States' OR crosswalk.to_val IS NOT NULL
GROUP BY weekly.time_value, weekly.state_name, crosswalk.to_val;

-- Tripwire: every time_value must be an MMWR Saturday. All history since 2020
-- is; a non-Saturday means the upstream week convention changed and the
-- pipeline must not guess (ISO-based snapping mis-assigns Sundays).
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM {{ params.source }}.{{ params.to_table_name }}
        WHERE EXTRACT(ISODOW FROM time_value) <> 6
    ) THEN
        RAISE EXCEPTION 'nchs_mortality: non-Saturday week_ending_date found; upstream week convention changed';
    END IF;
END $$;
