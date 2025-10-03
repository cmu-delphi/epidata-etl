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
-- SET work_mem = '32MB';

-- Drop the load table if it exists to prevent errors.
DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }}__{{ ds_nodash }};

-- Create the load table.
CREATE TABLE {{ params.source }}.{{ params.to_table_name }}__{{ ds_nodash }} AS
-- Crosswalk table rows are at the census tract level. Group these up to (likely
-- larger) regions in the intersection of from/to geocodes.
WITH crosswalk AS (
  SELECT
      {{ params.from_code }},
      {{ params.to_code }},
      SUM(population) AS pop
  FROM
      {{ params.crosswalk_table_name }}
  WHERE
      version_id = {{ params.crosswalk_version }}
  GROUP BY
      {{ params.from_code }}, {{ params.to_code }}
),
-- Get the source code populations to convert the source from a count to a rate
-- This doesn't need to account for NA's, since it doesn't effect the values in non-na locations
source_pop AS (
  SELECT
      {{ params.from_code }},
      CAST(SUM(population) AS float) AS pop
  FROM
      {{ params.crosswalk_table_name }} pop_table
  -- Filter to just the present from_geos.
  WHERE
      version_id = {{ params.crosswalk_version }}
  GROUP BY
      {{ params.from_code }}
),
-- to return to a count-like after imputing on a rate-like scale, we need to
-- multiply by the total populations, regardless of missingness (since we are
-- treating those locations as having been imputed using the average rate value)
target_pop AS (
  SELECT
      {{ params.to_code }},
      CAST(SUM(population) AS float) AS pop
  FROM
      {{ params.crosswalk_table_name }} pop_table
  -- Filter to just the present to_geos.
  WHERE
      version_id = {{ params.crosswalk_version }}
  GROUP BY
      {{ params.to_code }}
),
-- Get the unique keys in the data (i.e. time_value and geo_key pairs).
data_keys AS (
  SELECT DISTINCT
      {% for group_col in params.group_by_cols -%}
        {{ group_col }},
      {% endfor -%}
      {{ params.from_geo_col }}
  FROM
      {{ params.source }}.{{ params.from_table_name }}__{{ ds_nodash }}
  WHERE
    -- TODO: This breaks because the filter conditions hard-code data_table?
    -- Filter conditions applied to data table.
    -- {{ params.filter_conditions }} AND
    -- Also filter out nulls and NaNs.
    {% for data_col in params.data_cols -%}
      {% if not loop.last -%}
        {{ data_col }} IS NOT NULL AND
        CAST({{ data_col }} AS float4) != 'NaN' AND
      {% else -%}
        {{ data_col }} IS NOT NULL AND
        CAST({{ data_col }} AS float4) != 'NaN'
      {% endif -%}
    {% endfor -%}
),
-- Get the total population in the target code so we can re-normalize later,
-- converting it to a float to get division correct. In this version, we do not
-- include non-reporting source geos in the total population.
target_nonmissing_pop AS (
  SELECT
      {% for group_col in params.group_by_cols -%}
        {{ group_col }},
      {% endfor -%}
      {{ params.to_code }},
      CAST(SUM(population) AS float) AS pop
  FROM
      {{ params.crosswalk_table_name }} pop_table
  -- Filter to just the present from_geos.
  INNER JOIN data_keys
  ON
    data_keys.{{ params.from_geo_col }} = pop_table.{{ params.from_code }}
  WHERE
      version_id = {{ params.crosswalk_version }}
  GROUP BY
      {% for group_col in params.group_by_cols -%}
        {{ group_col }},
      {% endfor -%}
      {{ params.to_code }}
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
    {% for data_col in params.data_cols -%}
      {% if not loop.last -%}
        SUM(NULLIF(CAST({{ data_col }} AS float8), 'NaN') / source_pop.pop * crosswalk.pop / target_nonmissing_pop.pop * target_pop.pop) AS val,
      {% else -%}
        SUM(NULLIF(CAST({{ data_col }} AS float8), 'NaN') / source_pop.pop * crosswalk.pop / target_nonmissing_pop.pop * target_pop.pop) AS val
      {% endif -%}
    {% endfor -%}
FROM
    {{ params.source }}.{{ params.from_table_name }}__{{ ds_nodash }} data_table
RIGHT JOIN
    crosswalk
ON
    -- Join crosswalk on source geocode.
    data_table.{{ params.from_geo_col }} = crosswalk.{{ params.from_code }}
RIGHT JOIN
    source_pop
ON
    crosswalk.{{ params.from_code }} = source_pop.{{ params.from_code }}
RIGHT JOIN
    target_pop
ON
    crosswalk.{{ params.to_code }} = target_pop.{{ params.to_code }}
RIGHT JOIN
    target_nonmissing_pop
ON
    -- Join total population on keys and target geocode.
    {% for group_col in params.group_by_cols -%}
      data_table.{{ group_col }} = target_nonmissing_pop.{{ group_col }} AND
    {% endfor -%}
    crosswalk.{{ params.to_code }} = target_nonmissing_pop.{{ params.to_code }}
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
    -- TODO: We probably need to get some custom per-geo-code filtering. This is
    -- a temporary solution. A concrete instance where this comes up: our
    -- crosswalk has rows where the hrr is " " and the name says "not in an
    -- HRR".
    crosswalk.{{ params.to_code }} IS NOT NULL AND
    crosswalk.{{ params.to_code }} != '' AND
    crosswalk.{{ params.to_code }} != ' ' AND
    crosswalk.{{ params.to_code }} != 'NA'
ORDER BY
  crosswalk.{{ params.to_code }},
  {% for group_col in params.group_by_cols -%}
    {% if not loop.last -%}
      data_table.{{ group_col }},
    {% else -%}
      data_table.{{ group_col }}
    {% endif -%}
  {% endfor -%};
