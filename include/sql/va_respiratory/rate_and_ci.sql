-- Add the published per-100k rate signals, with Wilson 90% CI, and drop their redundant intermediates.
--
-- Cases: *_cases_7dav -> *_cases_per_100k_7dav. Vaccines: every *_vaccines_..._cumulative (season
-- for all three pathogens, plus RSV's lifetime) keeps its count and gains a parallel *_per_100k.
-- Vaccines never publish an incidence signal, so take_7dav skips them.
-- Rate = value / enrollees(geo) * 100k, with enrollees from the VA crosswalk's _geo_pop.
INSERT INTO {{ params.source }}.{{ params.long_table_name }}
    (signal, geo_type, geo_value, fill_method, time_value, value, ci_lower, ci_upper)
WITH excess AS (
    -- Co-located facilities (Long Beach, New York Harbor) are assigned counties they share with
    -- another facility, so those counties' enrollees land in _geo_pop twice for every aggregate geo
    -- they roll up to. Each one's own _pairs population into a geo is that excess. _pairs has no
    -- same-type rows, so catchment-grain pop (per-facility, already correct) is left alone.
    SELECT to_type AS geo_type, to_val AS geo_value, SUM(pop) AS pop
    FROM {{ params.crosswalk_table_name }}_pairs
    WHERE from_type = 'va_catchment'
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
rates AS (
    SELECT
        CASE WHEN l.signal ~ '_cases_7dav$'
            THEN regexp_replace(l.signal, '_cases_7dav$', '_cases_per_100k_7dav')
            ELSE l.signal || '_per_100k'
        END AS signal,
        l.geo_type, l.geo_value, l.fill_method, l.time_value, l.value, e.n,
        -- Clamped so a revised count above the denominator can't push p out of [0, 1].
        -- GREATEST/LEAST skip NULLs, hence the explicit guard.
        CASE WHEN l.value IS NOT NULL THEN LEAST(GREATEST(l.value / e.n, 0), 1) END AS p
    FROM {{ params.source }}.{{ params.long_table_name }} l
    LEFT JOIN enrollees e ON e.geo_type = l.geo_type AND e.geo_value = l.geo_value
    WHERE l.signal ~ '_cases_7dav$' OR l.signal ~ '_vaccines_(season|lifetime)_cumulative$'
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
    signal, geo_type, geo_value, fill_method, time_value,
    ROUND((value / n * 100000)::numeric, 4),
    ROUND(((center - margin) * 100000)::numeric, 4),
    ROUND(((center + margin) * 100000)::numeric, 4)
FROM bounds;

DELETE FROM {{ params.source }}.{{ params.long_table_name }}
WHERE signal ~ '_cases_7dav$';
