{%- macro partition_cols() -%}
    {%- if params.extra_partition_cols is defined and params.extra_partition_cols -%}
        {%- for col in params.extra_partition_cols -%}
            , t.{{ col }}
        {%- endfor -%}
    {%- endif -%}
{%- endmacro -%}

{%- macro min_time_filter() -%}
    {%- if params.padding_interval is defined and params.padding_interval -%}
        WHERE time_value >= (
            SELECT
                MIN(time_value)
                FROM {{ params.source }}.{{ params.source_table_name }}
        ) + {{ params.padding_interval }}
    {%- endif -%}
{%- endmacro -%}

DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};
-- Generate a complete set of time_values bounded by the earliest and latest time_values
-- seen in the source table.
CREATE TABLE {{ params.source }}.{{ params.to_table_name }} AS
WITH full_date_range AS (
    SELECT
        generate_series(
            (SELECT MIN(time_value) FROM {{ params.source }}.{{ params.from_table_name }}),
            (SELECT MAX(time_value) FROM {{ params.source }}.{{ params.from_table_name }}),
            '{{ params.date_interval }}'
        )::date AS time_value
),
all_dates_all_geos AS (
    SELECT *
    FROM full_date_range
    CROSS JOIN (
        SELECT DISTINCT(geo_value) AS geo_value
        FROM {{ params.source }}.{{ params.from_table_name }}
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
        t.{{ params.signal_col }}
        {{ partition_cols() }}
    FROM all_dates_all_geos as d
    LEFT JOIN {{ params.source }}.{{ params.from_table_name }} AS t
        ON d.time_value = t.time_value
        AND d.geo_value = t.geo_value
)
-- Calculate the moving average, requiring at least params.min_required_values days with 
-- available data to report the average of the remaining values.
SELECT *
FROM (
    SELECT
        t.geo_value,
        t.time_value,
        {{ partition_cols() | replace(", ", "") }},  {# strip the ", " prefix for bare col names in SELECT #}
        CASE
            WHEN COUNT({{ params.signal_col }}) OVER w >= {{ params.min_required_values }}
            THEN AVG({{ params.signal_col }}) OVER w
            ELSE NULL
        END AS {{ params.smoothed_col }}
    FROM source_with_all_dates AS t
    WINDOW w AS (
        PARTITION BY t.geo_value {{ partition_cols() }}
        ORDER BY t.time_value
        RANGE BETWEEN INTERVAL '{{ params.lookback_interval }}' PRECEDING AND CURRENT ROW
    )
) as t2
{{ min_time_filter() | default('', true) }}
;