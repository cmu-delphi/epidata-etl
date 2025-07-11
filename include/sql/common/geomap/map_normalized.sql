-- Contains the logic for transforming a signal from geo to geo, assuming that
-- the input data is normalized (currently by the from geo population, but in
-- the future more generally) and the output is also desired normalized.
DROP TABLE IF EXISTS {{ params.to_table_name }};

CREATE TABLE {{ params.to_table_name }} AS
-- Crosswalk table rows are at the census tract level. Group these up to (likely
-- larger) regions in the intersection of from/to geocodes.
WITH reduced_crosswalk ({{ params.from_code }}, {{ params.to_code }}, pop) AS (
  SELECT
      {{ params.from_code }},
      {{ params.to_code }},
      SUM(population) AS pop
  FROM
      {{ params.crosswalk_schema }}.{{ params.crosswalk_table_name }}
  WHERE
      version_id = {{ params.crosswalk_version }}
  GROUP BY
      {{ params.from_code }}, {{ params.to_code }}
),
-- Get the total population in the target code so we can re-normalize later,
-- converting it to a float to get division correct.
total_crosswalk ({{ params.to_code }}, total_pop) AS (
  SELECT
      {{ params.to_code }},
      CAST(SUM(population) AS float) AS total_pop
  FROM
      {{ params.crosswalk_schema }}.{{ params.crosswalk_table_name }}
  WHERE
      version_id = {{ params.crosswalk_version }}
  GROUP BY
      {{ params.to_code }}
)
SELECT
    {{ params.group_by_cols_str }},
    cwt.{{ params.to_code }} AS {{ params.to_geo_col }},
    -- Weight the sum by the intersection population and normalize by the tocode
    -- total population.
    {% for data_col, to_col in params.data_to_zip -%}
      {% if not loop.last -%}
        SUM({{ data_col }} * cwt.pop) / total_cwt.total_pop AS {{ to_col }},
      {% else -%}
        SUM({{ data_col }} * cwt.pop) / total_cwt.total_pop AS {{ to_col }}
      {% endif -%}
    {% endfor -%}
FROM
    {{ params.data_table_name }} dt
LEFT JOIN
    reduced_crosswalk cwt
ON
    -- the data's geo_value needs to match the from_code
    dt.{{ params.from_geo_col }} = cwt.{{ params.from_code }}
LEFT JOIN
    total_crosswalk total_cwt
ON
    -- we're dividing by the total population of the to_code
    cwt.{{ params.to_code }} = total_cwt.{{ params.to_code }}
WHERE
    {{ params.filter_conditions }}
GROUP BY
    {{ params.group_by_cols_str }}, cwt.{{ params.to_code }}, total_cwt.total_pop;
