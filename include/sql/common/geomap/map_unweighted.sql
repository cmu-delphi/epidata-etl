-- Currently unused transformation, but keeping the code around in case it
-- becomes useful later.
DROP TABLE IF EXISTS {{ params.to_table_name }};

CREATE TABLE {{ params.to_table_name }} AS
WITH reduced_crosswalk ({{ params.from_code }}, {{ params.to_code }}) AS (
  -- only selects distinct, rather than summing population
  SELECT DISTINCT
      {{ params.from_code }},
      {{ params.to_code }}
  FROM
      {{ params.crosswalk_schema }}.{{ params.crosswalk_table_name }} crosswalk
  WHERE
      {{ params.crosswalk_version }} = crosswalk.version_id
)
SELECT
    {{ params.group_by_cols_str }},
    cwt.{{ params.to_code }} AS {{ params.to_geo_col }},
    -- aggregate via simple sum
    {% for data_col, to_col in params.data_to_zip -%}
      {% if not loop.last -%}
        SUM({{ data_col }}) AS {{ to_col }},
      {% else -%}
        SUM({{ data_col }}) AS {{ to_col }}
      {% endif -%}
    {% endfor -%}
FROM
    {{ params.data_table_name }} dt
LEFT JOIN
    reduced_crosswalk cwt
ON
    dt.{{ params.from_geo_col }} = cwt.{{ params.from_code }}
WHERE
    {{ params.filter_conditions }}
GROUP BY
    dt.{{ params.group_by_cols_str }},
    cwt.{{ params.to_code }};
