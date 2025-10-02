-- Contains the logic for transforming a signal from geo to geo, assuming that
-- the input and output data is count-like data. If a geo-code we
-- expect to exist is not reported by the source, this code will zero-fill it

-- Tips:
-- - Understanding this query is easier if you look at the rendered version in
--   Airflow logs.

-- TODO: Experimental setting to improve performance.
-- See: https://wiki.postgresql.org/wiki/Tuning_Your_PostgreSQL_Server#work_mem
-- This setting lasts for the user session.
-- SET work_mem = '32MB';

-- Drop the load table if it exists to prevent errors.
DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }}__{{ ds_nodash }};

CREATE TABLE {{ params.source }}.{{ params.to_table_name }}__{{ ds_nodash }} AS
-- Crosswalk table rows are at the census tract level. Group these up to (likely
-- larger) regions  in the intersection of from/to geocodes.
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
-- Get the total population in the from code so we can contribute to each tocode
-- a fraction of the value corresponding to (fromcode \intersect tocode) /
-- fromcode. Converting it to a float to get division correct
source_geo_pop AS (
  SELECT
      {{ params.from_code }},
      CAST(SUM(population) AS float) AS pop
  FROM
      {{ params.crosswalk_table_name }}
  WHERE
      version_id = {{ params.crosswalk_version }}
  GROUP BY
  -- TODO what if from_code is NULL in the crosswalk?
  -- what do we do with from_codes not present in the dataset
      {{ params.from_code }}
)
SELECT
    {% for group_col in params.group_by_cols -%}
      {{ group_col }},
    {% endfor -%}
    crosswalk.{{ params.to_code }} AS {{ params.to_geo_col }},
    -- Each tocode receives a fraction of the value from each fromcode,
    -- depending on fromcode-tocode population in the intersection and the
    -- fromcode total population.
    {% for data_col in params.data_cols -%}
      {% if not loop.last -%}
        SUM(NULLIF(CAST({{ data_col }} AS float8), 'NaN') * crosswalk.pop / source_geo_pop.pop)  AS val,
      {% else -%}
        SUM(NULLIF(CAST({{ data_col }} AS float8), 'NaN') * crosswalk.pop / source_geo_pop.pop) AS val
      {% endif -%}
    {% endfor -%}
FROM
    {{ params.source }}.{{ params.from_table_name }}__{{ ds_nodash }} data_table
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
