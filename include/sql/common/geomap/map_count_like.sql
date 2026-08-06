-- Contains the logic for transforming a signal from geo to geo, assuming that
-- the input and output data is count-like data. If a geo-code we
-- expect to exist is not reported by the source, this code will zero-fill it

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
-- Precomputed total population per from_code geography.
source_geo_pop AS (
  SELECT
      geo_val AS {{ params.from_code }},
      CAST(pop AS float) AS pop
  FROM
      {{ params.crosswalk_table_name }}_geo_pop
  WHERE
      geo_type = '{{ params.from_code }}'
)
SELECT
    {% for group_col in params.group_by_cols -%}
      {{ group_col }},
    {% endfor -%}
    crosswalk.{{ params.to_code }} AS {{ params.to_geo_col }},
    -- Each tocode receives a fraction of the value from each fromcode,
    -- depending on fromcode-tocode population in the intersection and the
    -- fromcode total population.
    {% for data_col, data_col_to in params.data_cols -%}
        SUM(NULLIF(CAST({{ data_col }} AS float8), 'NaN') * crosswalk.pop / source_geo_pop.pop)  AS {{ data_col_to }}{{ "" if loop.last else ", " }}
    {% endfor -%}
FROM
    {{ params.source }}.{{ params.from_table_name }} data_table
RIGHT JOIN
    crosswalk
ON
    -- the data's geo_value needs to match the from_code
    data_table.{{ params.from_geo_col }} = crosswalk.{{ params.from_code }}
RIGHT JOIN
    source_geo_pop
ON
    -- we're dividing by the total population of the to_code
    crosswalk.{{ params.from_code }} = source_geo_pop.{{ params.from_code }}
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
      {{ group_col }},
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
