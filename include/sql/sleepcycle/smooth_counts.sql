-- 7-day smoothing of the count signals, in count space.
--
-- Post-processing on already-noised counts: no privacy budget is spent. We smooth
-- numerator AND denominator counts identically (each is just another additive
-- measure); the ratio of two smoothed counts in the final post-process is the
-- denominator-weighted pooled rate -- in that ratio the window size cancels, so a
-- windowed MEAN here gives mean(num)/mean(denom) == sum(num)/sum(denom) over the
-- shared present days. We report a value only on days with at least
-- params.min_required of the window present.
--
-- NOTE: this smooths over the dates that already exist per (geo, measure); it does
-- not gap-fill missing calendar dates (kept deliberately simple -- see
-- docs/README.md; revisit if we ever need calendar-complete smoothed output).

DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};

CREATE TABLE {{ params.source }}.{{ params.to_table_name }} AS
SELECT
    time_value,
    geo_type,
    geo_value,
    measure,
    CASE
        WHEN COUNT(value) OVER w >= {{ params.min_required }}
        THEN AVG(value) OVER w
        ELSE NULL
    END AS value
FROM {{ params.source }}.{{ params.from_table_name }}
WINDOW w AS (
    PARTITION BY geo_type, geo_value, measure
    ORDER BY time_value
    -- A {{ params.window_days }}-day window: current day plus the preceding ones.
    RANGE BETWEEN INTERVAL '{{ params.window_days - 1 }} days' PRECEDING AND CURRENT ROW
)
;

CREATE INDEX ON {{ params.source }}.{{ params.to_table_name }} (measure, geo_type, geo_value, time_value);
ANALYZE {{ params.source }}.{{ params.to_table_name }};
