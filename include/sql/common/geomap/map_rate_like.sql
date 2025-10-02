-- Contains the logic for transforming a signal from geo to geo, assuming that
-- the input and output data should be treated like rates, that is they scale
-- independently of the population of a geography. Examples include literal
-- rates per 10k, percentage of ER visits, and value relative to the maximum
-- seen (useful in wastewater). If a geo-code we expect to exist is not reported
-- by the source, this code will zero-fill it (this is because when we normalize
-- by the target code population, we include the missing geo-code in the
-- denominator).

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
-- Get the total population in the target code so we can re-normalize later,
-- converting it to a float to get division correct. In this version, we include
-- non-reporting source geos in the total population.
target_code_pop AS (
  SELECT
      {{ params.to_code }},
      CAST(SUM(population) AS float) AS pop
  FROM
      {{ params.crosswalk_table_name }}
  WHERE
      version_id = {{ params.crosswalk_version }}
  GROUP BY
      {{ params.to_code }}
)
-- This is the main query. Roughly, it does the following:
-- 1. We combine the data table with the crosswalk table on the source geocode
--    and the total population table.
-- 2. We weigh the value in each data column by the population fraction of the
--    source geo that intersects with the target geo.
-- 3. Then we sum over all the contributions of each source geo to a given
--    target geo and normalize by dividing by the target geo population total.
SELECT
    {% for group_col in params.group_by_cols -%}
      {{ group_col }},
    {% endfor -%}
    crosswalk.{{ params.to_code }} AS {{ params.to_geo_col }},
    {% for data_col in params.data_cols -%}
      {% if not loop.last -%}
        SUM(NULLIF(CAST({{ data_col }} AS float8), 'NaN') * crosswalk.pop / target_code_pop.pop) AS val,
      {% else -%}
        SUM(NULLIF(CAST({{ data_col }} AS float8), 'NaN') * crosswalk.pop / target_code_pop.pop) AS val
      {% endif -%}
    {% endfor -%}
FROM
    {{ params.source }}.{{ params.from_table_name }}_{{ ds_nodash }} data_table
RIGHT JOIN
    crosswalk
ON
    -- Join crosswalk on source geocode.
    data_table.{{ params.from_geo_col }} = crosswalk.{{ params.from_code }}
RIGHT JOIN
    target_code_pop
ON
    -- Join total population on target geocode.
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
      {{ group_col }},
    {% endfor -%}
    crosswalk.{{ params.to_code }}
HAVING
    -- TODO: We probably need to get some custom per-geo-code filtering. This is
    -- a temporary solution.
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
