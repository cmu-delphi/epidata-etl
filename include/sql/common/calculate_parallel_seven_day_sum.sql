-- mirror of calculate_seven_day_ave that instead:
-- 1. only sums, and doesn't take an average value
-- 2. handles multiple rows
DROP TABLE IF EXISTS {{ params.source }}.{{ params.result_table_name }};

CREATE TABLE {{ params.source }}.{{ params.result_table_name }} AS
-- Generate a complete set of time_values bounded by the earliest and latest time_values
-- seen in the source table.
WITH full_date_range AS (
    SELECT
        generate_series(
            (
                SELECT
                    MIN(time_value)
                    FROM {{ params.source }}.{{ params.source_table_name }}
            ),
            (
                SELECT
                    MAX(time_value)
                    FROM {{ params.source }}.{{ params.source_table_name }}
            ),
            '1 day'
        -- `generate_series` creates a list of datetimes. Cast back to date.
        )::date AS time_value
),
all_dates_all_geos AS (
    SELECT
        *
    FROM full_date_range
    CROSS JOIN (
        SELECT
            DISTINCT(geo_value) AS geo_value
        FROM {{ params.source }}.{{ params.source_table_name }}
    ) as t
),
-- Join the complete set of dates and the source table. Since the moving
-- average calculation only reports values for dates that are already included
-- in the raw data, the source data must include a complete set of dates so
-- that we can report the moving average on missing dates, too.
source_with_all_dates AS (
    SELECT
        d.geo_value,
        d.time_value,
      {% for signal_col in params.signal_cols -%}
        t.{{ signal_col }}{{"" if loop.last else ", " }}
      {% endfor -%}
    FROM all_dates_all_geos as d
    LEFT JOIN
        {{ params.source }}.{{ params.source_table_name }} AS t
    ON
        d.time_value = t.time_value
        AND d.geo_value = t.geo_value
)

-- Calculate the moving average. Allow up to 2 days' values to be missing and
-- still report the average of the remaining values.
SELECT
  *
FROM (
  SELECT
      t.geo_value,
      t.time_value,
    {% for signal_col in params.signal_cols -%}
      CASE
          -- Count ignores NULLs, but counts NaNs
          WHEN COUNT({{ signal_col }}) OVER w >= 5
          -- Avg ignores NULLs (in numerator and denominator), but counts NaNs
          THEN SUM({{ signal_col }}) OVER w 
          ELSE NULL
      END AS {{ signal_col }}{{"" if loop.last else ", " }}
    {% endfor -%}
  FROM source_with_all_dates AS t
  WINDOW w AS (
      PARTITION BY t.geo_value ORDER BY t.time_value
      RANGE BETWEEN INTERVAL '6 day' PRECEDING AND CURRENT ROW
  )
) as t2
-- Drop first 6 dates because they always leave out data.
WHERE time_value >= (
    SELECT
        MIN(time_value)
        FROM {{ params.source }}.{{ params.source_table_name }}
) + 6
;
