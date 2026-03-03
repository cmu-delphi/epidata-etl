-- mirror of calculate_seven_day_ave that instead:
-- 1. only sums, and doesn't take an average value
-- 2. handles multiple rows
--
-- Note: `min_allowed_week_size` should by default be set to 5. This requires
-- each 7-day window to have at least 5 days of data available. Missings
-- (NULL) are implicitly filled with 0. When there are more than 2 missing
-- days, the result for that 7-day window will be set to NULL. Any NaNs turn
-- the result for that 7-day window to NaN.
--
-- However, if a source uses missings to denote true 0s,
-- `min_allowed_week_size` can be set to 0 and no NULL results will be
-- created. A 7-day window with no rows of data will `SUM()` to NULL, but we
-- manually fill all resulting NULLs (in value columns only) with 0.
--
-- Other values should not be used for `min_allowed_week_size`.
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
-- sum calculation only reports values for dates that are already included
-- in the raw data, the source data must include a complete set of dates so
-- that we can report the moving sum on missing dates, too.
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

-- Calculate the moving sum. Allow up to 7-`min_allowed_week_size` days'
-- values (2 values by default) to be missing and still report the sum of the
-- remaining values.
SELECT
  *
FROM (
  SELECT
      t.geo_value,
      t.time_value,
    {% for signal_col in params.signal_cols -%}
      CASE
          -- Count ignores NULLs, but counts NaNs. So a 7-day window with the
          -- values [5, 4, NULL, NaN, NULL] and 2 implicit missings (2
          -- non-present dates within the 7-day window) will have a window
          -- size/`COUNT` of 3 ([5, 4, NaN]).
          WHEN COUNT({{ signal_col }}) OVER w >= {{ params.min_allowed_week_size }}
          -- NULLs are ignored (implicitly filled with 0), but any NaNs turn the result into a NaN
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

-- Fill NULLs in value columns with 0 when 7-day windows are allowed to be
-- totally empty (`min_allowed_week_size` == 0).
{% if params.min_allowed_week_size == 0 -%}
  {% for signal_col in params.signal_cols -%}
    UPDATE {{ params.source }}.{{ params.result_table_name }}
    SET {{ signal_col }} = 0
    WHERE {{ signal_col }} IS NULL;
  {% endfor -%}
{% endif -%}
