-- Generate a complete set of dates bounded by the earliest and latest dates
-- seen in the source table.
WITH full_date_range AS (
    SELECT
        generate_series(
            (
                SELECT
                    MIN(date)
                    FROM {{ params.source }}.{{ params.source_table_name }}_{{ ds_nodash }}
            ),
            (
                SELECT
                    MAX(date)
                    FROM {{ params.source }}.{{ params.source_table_name }}_{{ ds_nodash }}
            ),
            '1 day'
        -- `generate_series` creates a list of datetimes. Cast back to date.
        )::date AS date
),
all_dates_all_geos AS (
    SELECT
        *
    FROM full_date_range
    CROSS JOIN (
        SELECT
            DISTINCT(geo_id) AS geo_id
        FROM {{ params.source }}.{{ params.source_table_name }}_{{ ds_nodash }}
    ) as t
)
,
-- Join the complete set of dates and the source table. Since the moving
-- average calculation only reports values for dates that are already included
-- in the raw data, the source data must include a complete set of dates so
-- that we can report the moving average on missing dates, too.
source_with_all_dates AS (
    SELECT
        d.geo_id,
        d.date,
        t.{{ params.signal_col }}
    FROM all_dates_all_geos as d
    LEFT JOIN
        {{ params.source }}.{{ params.source_table_name }}_{{ ds_nodash }} AS t
    ON
        d.date = t.date
        AND d.geo_id = t.geo_id
)

-- Calculate the moving average. Allow up to 2 days' values to be missing and
-- still report the average of the remaining values.
INSERT INTO {{ params.source }}.{{ params.result_table_name }}_{{ ds_nodash }} (
    geo_id,
    date,
    {{ params.smoothed_col }}
)
SELECT
  *
FROM (
  SELECT
      t.geo_id,
      t.date,
      CASE
          -- Allow up to 2 missing values in the last 7 days
          -- Count ignores NULLs, but counts NaNs
          WHEN COUNT({{ params.signal_col }}) OVER w >= 5
          -- Avg ignores NULLs (in numerator and denominator), but counts NaNs
          THEN AVG({{ params.signal_col }}) OVER w
          ELSE NULL
      END AS {{ params.smoothed_col }}
  FROM source_with_all_dates AS t
  WINDOW w AS (
      PARTITION BY t.geo_id ORDER BY t.date
      RANGE BETWEEN INTERVAL '6 day' PRECEDING AND CURRENT ROW
  )
) as t2
-- Drop first 6 dates because they always leave out data.
WHERE date >= (
    SELECT
        MIN(date)
        FROM {{ params.source }}.{{ params.source_table_name }}_{{ ds_nodash }}
) + 6
;
