-- From the staged window of cumulative (season-to-date) snapshots, derive at source grain the counts
-- to publish and the series each per-100k rate is computed from. The rate input is named for the
-- rate it becomes (params.rate_suffix), which is how vha_geomapping tells the two apart: daily
-- incidence for cases (params.daily), smoothed into the 7dav later; the cumulative for vaccinations.
--
-- Source behaviours this has to absorb, all measured on the real archive:
--
--  1. Missing (NULL) cells: unreported. Incidence spreads the next report's increase over the gap.
--     Censored '< 11' cells arrive as the imputed value (5), not NULL (see normalize_cases.sql).
--
--  2. Deflated snapshots: a report below the previous one that the next report recovers from,
--     cum(X) < cum(X-1) <= cum(X+1) (e.g. 67 -> 26 -> 68). The rate input holds cum(X-1) there, so
--     incidence is 0 on the dip and the next day gets cum(X+1) - cum(X-1). The newest report has no
--     next one and passes unguarded; RESTATE_DAYS is what lets the following run settle it.
--
--  3. Seasons: counts restart each October, so each season is its own series. VHA's Oct 1 file still
--     holds the old season and the reset first shows in the Oct 2 file, so seasons start Oct 2. A
--     season's first report has no incidence, as at the window's left edge: its count is not one day's cases.
DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};
CREATE TABLE {{ params.source }}.{{ params.to_table_name }} AS
WITH seasoned AS (
    -- NULLs are filtered before the windows, so a missing value is a missing reference date.
    SELECT
        signal, geo_type, geo_value, time_value, value,
        -- Oct 2 of the season time_value falls in. Shifting back 9 months 1 day puts Oct 2-Dec into the
        -- same calendar year as Jan-Oct 1 of the following year, so truncating gives the season.
        (date_trunc('year', time_value - INTERVAL '9 months 1 day') + INTERVAL '9 months 1 day')::date AS season_start,
        MIN(time_value) OVER (PARTITION BY signal, geo_type, geo_value) AS first_staged
    FROM {{ params.source }}.{{ params.from_table_name }}
    WHERE value IS NOT NULL
),
guarded AS (
    SELECT
        *,
        COALESCE(value < LAG(value) OVER w AND LEAD(value) OVER w >= LAG(value) OVER w, FALSE) AS is_deflated,
        LAG(time_value) OVER w AS prev_time_value
    FROM seasoned
    WINDOW w AS (PARTITION BY signal, geo_type, geo_value, season_start ORDER BY time_value)
),
held AS (
    SELECT
        *,
        CASE WHEN is_deflated THEN LAG(value) OVER w ELSE value END AS guarded_value
    FROM guarded
    WINDOW w AS (PARTITION BY signal, geo_type, geo_value, season_start ORDER BY time_value)
){% if params.daily %},
stepped AS (
    SELECT *, LAG(guarded_value) OVER w AS prev_guarded_value
    FROM held
    WINDOW w AS (PARTITION BY signal, geo_type, geo_value, season_start ORDER BY time_value)
),
spread AS (
    -- One row per day in (prev_time_value, time_value], each carrying the increase divided by the
    -- days it covered. A report with no predecessor in the window and season has no incidence.
    SELECT
        s.signal, s.geo_type, s.geo_value, gs::date AS time_value,
        (s.guarded_value - s.prev_guarded_value) / (s.time_value - s.prev_time_value)::double precision AS value,
        s.prev_time_value = s.first_staged AS from_first_staged
    FROM stepped s
    CROSS JOIN LATERAL generate_series(s.prev_time_value + 1, s.time_value, INTERVAL '1 day') AS gs
    WHERE s.prev_time_value IS NOT NULL
){% endif %}
SELECT cum.signal, cum.geo_type, cum.geo_value, cum.time_value, cum.value
FROM {{ params.source }}.{{ params.from_table_name }} cum
{%- if not params.publish_deflated_cumulative %}
-- PUBLISH_DEFLATED_CUMULATIVE off: skip the counts on deflated dates.
WHERE NOT EXISTS (
    SELECT 1 FROM guarded g
    WHERE g.is_deflated
      AND (g.signal, g.geo_type, g.geo_value, g.time_value) = (cum.signal, cum.geo_type, cum.geo_value, cum.time_value)
)
{%- endif %}

UNION ALL

{% if params.daily -%}
SELECT regexp_replace(signal, '_cumulative$', '{{ params.rate_suffix }}'), geo_type, geo_value, time_value, value
FROM spread
-- The oldest staged snapshot could be an unseen dip, so a positive increase from it may be a phantom
-- recovery we can't tell from real growth. A season's first report is a real base, not this edge.
WHERE NOT (from_first_staged AND value > 0)
{%- else -%}
SELECT regexp_replace(signal, '_cumulative$', '{{ params.rate_suffix }}'), geo_type, geo_value, time_value, guarded_value
FROM held
{%- endif %};
