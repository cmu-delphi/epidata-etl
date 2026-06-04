-- Contains the logic for transforming a signal from geo to geo, assuming that
-- the input and output data is rate-like. If a geo-code we expect to exist is
-- not reported by the source, this code will fill it with the population
-- weighted average of the other geo-codes (this is because when we normalize by
-- the target code population, we do not include the missing geo-code in the
-- denominator).

-- Tips:
-- - Understanding this query is easier if you look at the rendered version in
--   Airflow logs.

-- TODO: Experimental setting to improve performance.
-- See: https://wiki.postgresql.org/wiki/Tuning_Your_PostgreSQL_Server#work_mem
-- This setting lasts for the user session.
SET work_mem = '16MB';

-- Stopgap: the geo-to-geo join matches the source table against an aggregated
-- subquery on correlated keys (group cols + geo), which Postgres estimates as
-- rows=1 and plans as a nested loop that rescans the source thousands of times
-- (minutes per run). Forcing hash/merge joins sidesteps the misestimate.
-- TODO: remove once the windowed-denominator rewrite lands (drops the self-join).
SET enable_nestloop = off;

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
-- Get the unique keys in the data (i.e. time_value and geo_key pairs).
data_keys AS (
  SELECT DISTINCT
      {% for group_col in params.group_by_cols -%}
        {{ group_col }},
      {% endfor -%}
      {{ params.from_geo_col }}
  FROM
      {{ params.source }}.{{ params.from_table_name }} data_table
  WHERE
    -- Filter conditions applied to data table. These can reference data_table
    -- columns (the source is aliased as data_table here too), which matters for
    -- long tables holding multiple geo granularities at once: the average-fill
    -- denominator must be computed over the correct source-geo subset.
    {{ params.filter_conditions }} AND
    -- Also filter out nulls and NaNs.
    {% for data_col, data_col_to in params.data_cols -%}
        {{ data_col }} IS NOT NULL AND
        CAST({{ data_col }} AS float4) != 'NaN'{{"" if loop.last else " AND" }}
    {% endfor -%}
),
-- Total population of each to_code, summed only over present from_code values
-- (so missing source geos don't inflate the denominator — ave-fill behaviour).
target_code_pop AS (
  SELECT
      {% for group_col in params.group_by_cols -%}
        {{ group_col }},
      {% endfor -%}
      pair_table.to_val AS {{ params.to_code }},
      CAST(SUM(pair_table.pop) AS float) AS pop
  FROM
      {{ params.crosswalk_table_name }}_pairs pair_table
  -- Filter to just the present from_geos.
  INNER JOIN data_keys
  ON
    data_keys.{{ params.from_geo_col }} = pair_table.from_val
  WHERE
    pair_table.from_type = '{{ params.from_code }}' AND pair_table.to_type = '{{ params.to_code }}'
  GROUP BY
      {% for group_col in params.group_by_cols -%}
        {{ group_col }},
      {% endfor -%}
      pair_table.to_val
)
-- This is the main query. Roughly, it does the following:
-- 1. We combine the data table with the crosswalk table on the source geocode
--    and the total population table (joined on keys and source geo).
-- 2. We weigh the value in each data column by the population fraction of the
--    source geo that intersects with the target geo.
-- 3. Then we sum over all the contributions of each source geo to a given
--    target geo and normalize by dividing by the target geo population total.
SELECT
    {% for group_col in params.group_by_cols -%}
       data_table.{{ group_col }},
    {% endfor -%}
    crosswalk.{{ params.to_code }} AS {{ params.to_geo_col }},
    -- weight the sum by population, and divide by the total
    {% for data_col, data_col_to in params.data_cols -%}
        SUM(NULLIF(CAST({{ data_col }} AS float8), 'NaN') * crosswalk.pop / target_code_pop.pop) AS {{ data_col_to }}{{ "" if loop.last else ", " }}
    {% endfor -%}
FROM
    {{ params.source }}.{{ params.from_table_name }} data_table
RIGHT JOIN
    crosswalk
ON
    -- Join crosswalk on source geocode.
    data_table.{{ params.from_geo_col }} = crosswalk.{{ params.from_code }}
RIGHT JOIN
    target_code_pop
ON
    -- Join total population on keys and target geocode.
    {% for group_col in params.group_by_cols -%}
      data_table.{{ group_col }} = target_code_pop.{{ group_col }} AND
    {% endfor -%}
    crosswalk.{{ params.to_code }} = target_code_pop.{{ params.to_code }}
WHERE
    -- Drop NULLs that arise in the keys (time_value, etc.).
    -- Note that this will come up if the crosswalk contains a geocode that is
    -- not present in the source data.
    {% for group_col in params.group_by_cols -%}
      data_table.{{ group_col }} IS NOT NULL AND
    {% endfor -%}
    -- Any data filtering goes here (query planner will do this early).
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
ORDER BY
  crosswalk.{{ params.to_code }},
  {% for group_col in params.group_by_cols -%}
    {% if not loop.last -%}
      data_table.{{ group_col }},
    {% else -%}
      data_table.{{ group_col }}
    {% endif -%}
  {% endfor -%};
