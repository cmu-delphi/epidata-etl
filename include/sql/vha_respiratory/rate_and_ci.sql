-- Add the published per-100k rates, with Wilson 90% CI, to the long table, then trim it to the days
-- this run publishes.
--
-- The rate input (params.rate_input_table_name) is already named for its rate and ave-filled (see
-- va_geomapping): daily incidence for cases, smoothed here into the 7dav; the guarded cumulative for
-- vaccinations.
-- Rate = value / enrollees(geo) * 100k, with enrollees from the VHA crosswalk's _geo_pop, so the rate
-- covers only the children that reported.
--
-- The planner can misjudge the input's size and nested-loop the enrollees per rate row, which took
-- hours on a full-archive run. Off forces hash joins: enrollees computed once.
SET enable_nestloop = off;

INSERT INTO {{ params.source }}.{{ params.long_table_name }}
    (signal, geo_type, geo_value, fill_method, delphi_derived, time_value, value, ci_lower, ci_upper)
WITH excess AS (
    -- Co-located facilities (Long Beach, New York Harbor) are assigned counties they share with
    -- another facility, so those counties' enrollees land in _geo_pop twice for every aggregate geo
    -- they roll up to. Each one's own _pairs population into a geo is that excess. _pairs has no
    -- same-type rows, so catchment-grain pop (per-facility, already correct) is left alone.
    SELECT to_type AS geo_type, to_val AS geo_value, SUM(pop) AS pop
    FROM {{ params.crosswalk_table_name }}_pairs
    WHERE from_type = 'vha_catchment'
      AND from_val IN ({% for f in params.colocated %}'{{ f }}'{{ "," if not loop.last }}{% endfor %})
    GROUP BY to_type, to_val
),
enrollees AS (
    -- NULL unless positive, so a geo without a usable denominator gets NULL rate and CI.
    SELECT geo_type, geo_value, CASE WHEN n > 0 THEN n END AS n
    FROM (
        SELECT g.geo_type, g.geo_val AS geo_value, (g.pop - COALESCE(e.pop, 0))::double precision AS n
        FROM {{ params.crosswalk_table_name }}_geo_pop g
        LEFT JOIN excess e ON e.geo_type = g.geo_type AND e.geo_value = g.geo_val
    ) adjusted
),
rate_input AS (
{%- if params.smoothing_window_days %}
    -- Trailing average of the daily incidence over the present days, kept once min_required are
    -- present. Smoothed per season (see temporal_derivatives.sql), so no window mixes two and the
    -- first new-season value is on the min_required-th day of incidence. The shared smoother can't
    -- do this: it partitions by fixed columns and withholds every leading partial window.
    SELECT
        signal, geo_type, geo_value, fill_method, TRUE AS delphi_derived,  -- smoothed, so derived
        time_value,
        CASE WHEN COUNT(value) OVER w >= {{ params.smoothing_min_required }} THEN AVG(value) OVER w END AS value
    FROM {{ params.source }}.{{ params.rate_input_table_name }}
    WINDOW w AS (
        PARTITION BY signal, geo_type, geo_value, fill_method, delphi_derived,
            (date_trunc('year', time_value - INTERVAL '9 months 1 day') + INTERVAL '9 months 1 day')::date
        ORDER BY time_value
        RANGE BETWEEN INTERVAL '{{ params.smoothing_window_days - 1 }} days' PRECEDING AND CURRENT ROW
    )
{%- else %}
    SELECT signal, geo_type, geo_value, fill_method, delphi_derived, time_value, value
    FROM {{ params.source }}.{{ params.rate_input_table_name }}
{%- endif %}
),
rates AS (
    SELECT
        l.signal, l.geo_type, l.geo_value, l.fill_method, l.delphi_derived, l.time_value, l.value, e.n,
        -- A negative published rate (a deflation the guard couldn't absorb) gets no CI, so p is NULL
        -- there. Judged on the rounded rate, so float noise that publishes as 0 keeps its CI.
        -- Clamped so that noise or a revised count above the denominator can't push p out of [0, 1].
        CASE WHEN ROUND((l.value / e.n * 100000)::numeric, 4) >= 0 THEN LEAST(GREATEST(l.value / e.n, 0), 1) END AS p
    FROM rate_input l
    LEFT JOIN enrollees e ON e.geo_type = l.geo_type AND e.geo_value = l.geo_value
    WHERE l.value IS NOT NULL
),
bounds AS (
    -- Wilson score interval, z = 1.645 (90%).
    SELECT
        *,
        (p + POWER(1.645, 2) / (2 * n)) / (1 + POWER(1.645, 2) / n) AS center,
        1.645 * SQRT(p * (1 - p) / n + POWER(1.645, 2) / (4 * n * n)) / (1 + POWER(1.645, 2) / n) AS margin
    FROM rates
)
-- Stored to 4 decimals: one case smoothed over 7 days at the nation (~9.1M enrollees) is ~0.0016
-- per 100k, the smallest rate worth keeping; more digits are float noise.
SELECT
    signal, geo_type, geo_value, fill_method, delphi_derived, time_value,
    ROUND((value / n * 100000)::numeric, 4),
    ROUND(((center - margin) * 100000)::numeric, 4),
    ROUND(((center + margin) * 100000)::numeric, 4)
FROM bounds;

-- Keep [window_start - RESTATE_DAYS, anchor + forward_days). Earlier warmup days have truncated
-- 7dav windows, and the last forward day is staged only as the guard's lead for the day before.
DELETE FROM {{ params.source }}.{{ params.long_table_name }}
WHERE time_value < DATE '{{ params.window_start_time_value }}' - {{ params.restate_days }}
   OR time_value >= DATE '{{ params.anchor_time_value }}' + {{ params.forward_days }};

RESET enable_nestloop;
