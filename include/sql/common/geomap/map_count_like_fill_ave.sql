-- Contains the logic for transforming a signal from geo to geo, assuming that
-- the input and output data is unnormalized counts data. If a geo-code we
-- expect to exist is not reported by the source, this code will fill it with
-- the population weighted average of the other geo-codes (this is because when
-- we normalize by the target code population, we do not include the missing
-- geo-code in the denominator).

-- Tips:
-- - Understanding this query is easier if you look at the rendered version in
--   Airflow logs.

-- TODO: Experimental setting to improve performance.
-- See: https://wiki.postgresql.org/wiki/Tuning_Your_PostgreSQL_Server#work_mem
-- This setting lasts for the user session.
SET work_mem = '16MB';

-- Drop the load table if it exists to prevent errors.
DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};

-- Create the load table.
CREATE TABLE {{ params.source }}.{{ params.to_table_name }} AS
-- Precomputed pairwise population intersections for the (from_code, to_code) pair.
WITH crosswalk AS (
  SELECT
      from_val AS {{ params.from_code }},
      to_val AS {{ params.to_code }},
      pop
  FROM
      {{ params.crosswalk_table_name }}_pairs
  WHERE
      from_type = '{{ params.from_code }}' AND to_type = '{{ params.to_code }}'
),
-- Precomputed total population per from_code geography. Used to convert counts
-- to rates before imputing missing from_codes.
source_pop AS (
  SELECT
      geo_val AS {{ params.from_code }},
      CAST(pop AS float) AS pop
  FROM
      {{ params.crosswalk_table_name }}_geo_pop
  WHERE
      geo_type = '{{ params.from_code }}'
),
-- Precomputed total population per to_code geography. Used to scale imputed
-- rates back to counts after aggregation.
target_pop AS (
  SELECT
      geo_val AS {{ params.to_code }},
      CAST(pop AS float) AS pop
  FROM
      {{ params.crosswalk_table_name }}_geo_pop
  WHERE
      geo_type = '{{ params.to_code }}'
)
-- This is the main query. Roughly, it does the following:
-- 1. We combine the data table with the crosswalk table on the source geocode
--    and the per-geo total population tables.
-- 2. We weigh the value in each data column by the population fraction of the
--    source geo that intersects with the target geo.
-- 3. Then we sum over all the contributions of each source geo to a given
--    target geo and normalize.
--
-- The average-fill denominator (population of the *present* source geos for
-- each target geo) is just SUM(crosswalk.pop) over the same group as the
-- output, so we compute it inline as a sibling aggregate rather than as a
-- separate CTE joined back on the group keys. That earlier self-join matched
-- the source table against an aggregate on correlated keys, which Postgres
-- estimated as rows=1 and planned as a nested loop that rescanned the source
-- once per output row (minutes per run). The val-present filter that used to
-- scope that denominator now lives in the WHERE clause, so the inline SUM sees
-- exactly the present source geos (keys are unique per source table).
SELECT
    {% for group_col in params.group_by_cols -%}
       data_table.{{ group_col }},
    {% endfor -%}
    crosswalk.{{ params.to_code }} AS {{ params.to_geo_col }},
    -- Population-weighted sum over present source geos, scaled from the present
    -- population (SUM(crosswalk.pop)) up to the full target population.
    {% for data_col, data_col_to in params.data_cols -%}
        SUM(NULLIF(CAST({{ data_col }} AS float8), 'NaN') / source_pop.pop * crosswalk.pop)
          / SUM(crosswalk.pop) * MAX(target_pop.pop) AS {{ data_col_to }}{{ "" if loop.last else ", " }}
    {% endfor -%}
FROM
    {{ params.source }}.{{ params.from_table_name }} data_table
-- INNER join: only present source geos that intersect a target geo. Missing
-- source geos are handled by the denominator, not by emitting rows.
JOIN
    crosswalk
ON
    data_table.{{ params.from_geo_col }} = crosswalk.{{ params.from_code }}
-- LEFT joins: a from/to geo absent from the pop table nulls the numerator term
-- (so it contributes nothing) without dropping the row from SUM(crosswalk.pop).
LEFT JOIN
    source_pop
ON
    crosswalk.{{ params.from_code }} = source_pop.{{ params.from_code }}
LEFT JOIN
    target_pop
ON
    crosswalk.{{ params.to_code }} = target_pop.{{ params.to_code }}
WHERE
    -- Drop NULLs that arise in the keys (time_value, etc.).
    {% for group_col in params.group_by_cols -%}
      data_table.{{ group_col }} IS NOT NULL AND
    {% endfor -%}
    -- Restrict the denominator (and numerator) to present, non-NaN values. This
    -- filter previously lived in the data_keys CTE that scoped the denominator.
    {% for data_col, data_col_to in params.data_cols -%}
        {{ data_col }} IS NOT NULL AND
        CAST({{ data_col }} AS float4) != 'NaN' AND
    {% endfor -%}
    -- Any data filtering goes here (query planner will do this early). Note that
    -- for long source tables this selects the correct source-geo subset over
    -- which the average-fill denominator is computed.
    {{ params.filter_conditions }}
GROUP BY
    {% for group_col in params.group_by_cols -%}
       data_table.{{ group_col }},
    {% endfor -%}
    crosswalk.{{ params.to_code }}
HAVING
    -- The crosswalk is one wide row per census tract with optional membership
    -- in every target geography. A tract that isn't in any HRR shows up as a
    -- NULL hrr on a row that may still be valid for hhs/msa/etc., so the
    -- per-target NULL filter is intrinsic to the table shape, not a workaround.
    -- Sentinel values ('', ' ', 'NA') are normalized to NULL at parquet load.
    crosswalk.{{ params.to_code }} IS NOT NULL
-- This sort was originally put in to try to get some physical locality in
-- the versioning table but at this point we know it's compromised by a few
-- downstream effects: (a) often smoothing happens after this step and it is
-- not guaranteed to preserve sorting, (b) the versioning step relies on a lot
-- of UPDATE calls, which destroys locality guarantees (see Postgres MVCC for
-- more info, e.g. https://planetscale.com/blog/postgresql-mvcc). Eventually, we
-- might commit to a system with better physical locality guarantees.
ORDER BY
  crosswalk.{{ params.to_code }},
  {% for group_col in params.group_by_cols -%}
    {% if not loop.last -%}
      data_table.{{ group_col }},
    {% else -%}
      data_table.{{ group_col }}
    {% endif -%}
  {% endfor -%};
