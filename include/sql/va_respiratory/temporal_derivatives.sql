-- Daily incidence from the staged window of cumulative (season-to-date) snapshots.
--
-- Emits both indicators (cumulative and delta) into one table so a single geomap pass covers them.
--
-- Two source behaviours this has to absorb, both measured on the real archive:
--
--  1. Missing (NULL) cells: treated as unreported, so `spread` interpolates across them. Censored
--     '< 11' cells arrive as the imputed value (5), not NULL (see normalize_cases.sql).
--
--  2. Deflated snapshots: a report with a lower season-to-date count than the day before (e.g.
--     67 -> 26 -> 68), recovering the next day. `guarded` zeroes the dip and folds it into the
--     following day, so that day gets cum(X+1) - cum(X-1) instead of the raw, inflated cum(X+1) - cum(X).
--
-- The counts are season-to-date (Oct 1 - Sep 30), so they restart near zero every Oct 1. `stepped`
-- never differences across that boundary: a new season's first report accumulates from 0.
--
-- Note the guard needs the next day's delta to judge a day: at the right edge of the window, lead
-- is NULL, the comparison is NULL, and the delta passes through unguarded. That newest-date delta
-- is provisional, and RESTATE_DAYS is what lets the following run settle it.
DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};
CREATE TABLE {{ params.source }}.{{ params.to_table_name }} AS
WITH lagged AS (
    -- Previous reported snapshot per series. NULLs are filtered before the window, so a
    -- missing value is indistinguishable from a missing reference date.
    SELECT
        signal, geo_type, geo_value, time_value, value,
        -- Oct 1 of the season time_value falls in. Shifting back 9 months puts Oct-Dec into the
        -- same calendar year as Jan-Sep of the following year, so truncating gives the season.
        (date_trunc('year', time_value - INTERVAL '9 months') + INTERVAL '9 months')::date AS season_start,
        LAG(time_value) OVER w AS prev_time_value,
        LAG(value) OVER w AS prev_value
    FROM {{ params.source }}.{{ params.from_table_name }}
    WHERE value IS NOT NULL
    WINDOW w AS (PARTITION BY signal, geo_type, geo_value ORDER BY time_value)
),
stepped AS (
    -- Replace the predecessor when it belongs to the previous season.
    SELECT
        signal, geo_type, geo_value, time_value, value, season_start,
        CASE WHEN prev_time_value < season_start THEN season_start - 1 ELSE prev_time_value END AS prev_time_value,
        CASE WHEN prev_time_value < season_start THEN 0 ELSE prev_value END AS prev_value
    FROM lagged
),
spread AS (
    -- Turn each step into a daily rate. One row per day in (prev_time_value, time_value] -- left
    -- open, right closed -- each carrying the increase divided by the days it covered.
    SELECT
        s.signal, s.geo_type, s.geo_value, s.season_start,
        gs::date AS time_value,
        (s.value - s.prev_value) / (s.time_value - s.prev_time_value)::double precision AS value
    FROM stepped s
    CROSS JOIN LATERAL generate_series(s.prev_time_value + 1, s.time_value, INTERVAL '1 day') AS gs
    WHERE s.prev_time_value IS NOT NULL   -- left edge of the window: no predecessor, no delta
),
flagged AS (
    -- delta(X) is a deflated snapshot, not incidence, when it dips below zero and the next day
    -- recovers at least that much: value < 0 AND value + LEAD(value) >= 0.
    SELECT
        signal, geo_type, geo_value, time_value, value, season_start,
        COALESCE(value < 0 AND value + LEAD(value) OVER w >= 0, FALSE) AS is_deflated
    FROM spread
    WINDOW w AS (PARTITION BY signal, geo_type, geo_value, season_start ORDER BY time_value)
),
guarded AS (
    -- Zero the flagged day and fold its (negative) value into the day after, so the pair nets to
    -- the two-day change instead of a spike followed by an inflated recovery.
    SELECT
        signal, geo_type, geo_value, time_value, is_deflated,
        CASE
            WHEN is_deflated THEN 0
            WHEN COALESCE(LAG(is_deflated) OVER w, FALSE) THEN value + LAG(value) OVER w
            -- The first delta of a series differences against the oldest staged snapshot,
            -- which could be an unseen deflation dip, so a positive value here may be a phantom
            -- recovery we can't tell from real growth.
            WHEN LAG(time_value) OVER w IS NULL AND time_value > season_start AND value > 0 THEN NULL
            ELSE value
        END AS value
    FROM flagged
    WINDOW w AS (PARTITION BY signal, geo_type, geo_value, season_start ORDER BY time_value)
)
SELECT cum.signal, cum.geo_type, cum.geo_value, cum.time_value, cum.value
FROM {{ params.source }}.{{ params.from_table_name }} cum
{% if not params.publish_deflated_cumulative %}
-- Skip the cumulative on flagged dates when PUBLISH_DEFLATED_CUMULATIVE is off.
-- Default publishes VA's snapshot as served.
WHERE NOT EXISTS (
    SELECT 1 FROM flagged f
    WHERE f.is_deflated
      AND f.signal = cum.signal
      AND f.geo_type = cum.geo_type
      AND f.geo_value = cum.geo_value
      AND f.time_value = cum.time_value
)
{% endif %}

UNION ALL

SELECT
    regexp_replace(signal, '_cumulative$', '{{ params.delta_suffix }}') AS signal,
    geo_type, geo_value, time_value, value
FROM guarded
WHERE value IS NOT NULL;   -- drop the provisional left-edge day
