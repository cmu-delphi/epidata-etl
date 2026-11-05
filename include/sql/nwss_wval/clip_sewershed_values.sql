-- Clips the sewershed values that go into the pop-weighted aggregates.
--
-- A few sites report values far above the rest (up to 1e21). One of them
-- controls a pop-weighted mean, so the aggregates use the values clipped at a
-- cap. The cap of a signal changes on each CDC baseline reset, when CDC
-- recalculates the full history of the signal: it is the cap_quantile of all
-- sewershed values before that reset. A period that starts less than one year
-- after the first value takes the cap of the next period that has one. With
-- less than one year of data there is no cap, and the values are not clipped.
-- Periods that start after the last value are not made, so no cap uses data
-- from its own period.

DROP TABLE IF EXISTS {{ params.pipeline_id }}.{{ params.caps_table_name }};

CREATE TABLE {{ params.pipeline_id }}.{{ params.caps_table_name }} AS
WITH site_value AS (
    SELECT signal, time_value, value
    FROM {{ params.pipeline_id }}.{{ params.long_table_name }}
    WHERE geo_type = '{{ params.geo_type }}' AND value IS NOT NULL
),
signal_span AS (
    SELECT signal, MIN(time_value) AS first_time, MAX(time_value) AS last_time
    FROM site_value
    GROUP BY signal
),
period AS (
    SELECT
        reset.signal,
        MAKE_DATE(reset_year, reset.reset_month, reset.reset_day) AS period_start,
        signal_span.first_time
    FROM (
        VALUES
        {% for signal, month, day in params.baseline_resets -%}
        ('{{ signal }}', {{ month }}, {{ day }}){{ "," if not loop.last }}
        {% endfor -%}
    ) AS reset (signal, reset_month, reset_day)
    JOIN signal_span ON signal_span.signal = reset.signal
    CROSS JOIN LATERAL GENERATE_SERIES(
        EXTRACT(YEAR FROM signal_span.first_time)::INT - 1,
        EXTRACT(YEAR FROM signal_span.last_time)::INT
    ) AS reset_year
    WHERE MAKE_DATE(reset_year, reset.reset_month, reset.reset_day) <= signal_span.last_time
),
period_cap AS (
    SELECT
        period.signal,
        period.period_start,
        CASE WHEN period.first_time <= period.period_start - INTERVAL '1 year' + INTERVAL '7 days' THEN (
            SELECT PERCENTILE_CONT({{ params.cap_quantile }}) WITHIN GROUP (ORDER BY site_value.value)
            FROM site_value
            WHERE site_value.signal = period.signal AND site_value.time_value < period.period_start
        ) END AS cap
    FROM period
)
SELECT
    period_cap.signal,
    period_cap.period_start,
    COALESCE(period_cap.cap, (
        SELECT later.cap
        FROM period_cap later
        WHERE later.signal = period_cap.signal
            AND later.period_start > period_cap.period_start
            AND later.cap IS NOT NULL
        ORDER BY later.period_start
        LIMIT 1
    )) AS cap
FROM period_cap;

DROP TABLE IF EXISTS {{ params.pipeline_id }}.{{ params.clipped_table_name }};

-- LEAST ignores NULL, so a value with no cap stays as it is.
CREATE TABLE {{ params.pipeline_id }}.{{ params.clipped_table_name }} AS
SELECT
    long_table.signal,
    long_table.geo_type,
    long_table.geo_value,
    long_table.fill_method,
    long_table.time_value,
    CASE WHEN long_table.value IS NULL THEN NULL ELSE LEAST(long_table.value, period_cap.cap) END AS value
FROM {{ params.pipeline_id }}.{{ params.long_table_name }} long_table
LEFT JOIN LATERAL (
    SELECT caps.cap
    FROM {{ params.pipeline_id }}.{{ params.caps_table_name }} caps
    WHERE caps.signal = long_table.signal AND caps.period_start <= long_table.time_value
    ORDER BY caps.period_start DESC
    LIMIT 1
) period_cap ON TRUE
WHERE long_table.geo_type = '{{ params.geo_type }}';
