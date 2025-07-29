-- Contains the logic for transforming a signal from geo to geo, assuming that
-- the input data is unnormalized counts data and the output is desired also
-- unnormalized.
DROP TABLE IF EXISTS {{ params.to_table_name }};

CREATE TABLE {{ params.to_table_name }} AS
-- Crosswalk table rows are at the census tract level. Group these up to (likely
-- larger) regions  in the intersection of from/to geocodes.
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
-- Get the total population in the from code so we can contribute to each tocode
-- a fraction of the value corresponding to (fromcode \intersect tocode) /
-- fromcode. Converting it to a float to get division correct
total_crosswalk ({{ params.from_code }}, from_pop) AS (
  SELECT
      {{ params.from_code }},
      CAST(SUM(population) AS float) AS from_pop
  FROM
      {{ params.crosswalk_schema }}.{{ params.crosswalk_table_name }}
  WHERE
      version_id = {{ params.crosswalk_version }}
  GROUP BY
      {{ params.from_code }}
)
SELECT
    {{ params.group_by_cols_str }},
    cwt.{{ params.to_code }} AS {{ params.to_geo_col }},
    -- Each tocode receives a fraction of the value from each fromcode,
    -- depending on fromcode-tocode population in the intersection and the
    -- fromcode total population.
    {% for data_col, to_col in params.data_to_zip -%}
      {% if not loop.last -%}
        SUM({{ data_col }} * cwt.pop) / total_cwt.from_pop AS {{ to_col }},
      {% else -%}
        SUM({{ data_col }} * cwt.pop) / total_cwt.from_pop AS {{ to_col }}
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
    cwt.{{ params.from_code }} = total_cwt.{{ params.from_code }}
WHERE
    {{ params.filter_conditions }}
GROUP BY
    {{ params.group_by_cols_str }}, cwt.{{ params.to_code }}, total_cwt.from_pop;
