-- Smoothed pct_positive for one geo_res, across every age_group at once.
-- No geo level borrows from a parent geo; an undersampled region is just
-- suppressed by the min_obs gate below.
--
-- Ported from the legacy indicator's data_tools.smoothed_positive_prop (no-parent
-- branch): pool num_tests/num_positive over a trailing POOL_DAYS window per
-- (geo_value, age_group) -- age_group rides along through every CTE as an
-- extra grouping/partition key, same shape as geo_value, since it's a row
-- dimension now rather than a signal-name suffix -- then apply the same
-- Jeffreys correction as the raw signal. Counts for this run's affected
-- dates come from its own staging table; the rest of each window is read
-- back from already-versioned history (see INDICATOR_ANALYSIS_SUMMARY.md's
-- "why read from the versioned table" note).
--
-- Re-smooths every date whose window holds an affected date (each affected
-- date plus the POOL_DAYS - 1 days after it, up to the latest affected date),
-- so a straggler for an old date also corrects that date's smoothed value
-- and the smoothed values whose windows contain it.
--
-- params.smooth_through, when set, replaces the latest affected date as the
-- upper bound. A restate sets it, because the dates after its range can have
-- published smoothed values and no raw records.
WITH today_counts AS (
    SELECT geo_value, age_group, time_value, num_tests, num_positive
    FROM {{ params.pipeline_id }}.{{ params.from_table_name }}
),
target_dates AS (
    SELECT DISTINCT (affected.time_value + offset_days)::date AS time_value
    FROM (SELECT DISTINCT time_value FROM today_counts) affected,
        generate_series(0, {{ params.pool_window_days }}) offset_days
    WHERE affected.time_value + offset_days <= {% if params.smooth_through %}'{{ params.smooth_through }}'::date{% else %}(SELECT MAX(time_value) FROM today_counts){% endif %}
),
history_counts AS (
    -- Read the versioned table's own open rows directly rather than the
    -- main_latest matview -- see INDICATOR_ANALYSIS_SUMMARY.md's "why read
    -- from main, not main_latest" note. main_latest only reflects whatever
    -- was true as of its last REFRESH, which runs as a sibling of (not
    -- before) the dequeue that unblocks the next backfill run, so a
    -- same-day-or-later run can start before an earlier day's contribution
    -- has actually landed there. Reading main's open rows is exactly
    -- main_latest's own definition, transactionally current, and already
    -- covered by the unconditional `{table}_open_versions_idx` partial index.
    SELECT geo_value, age_group, time_value,
        MAX(value) FILTER (WHERE signal = '{{ params.tests_signal }}') AS num_tests,
        MAX(value) FILTER (WHERE signal = '{{ params.positive_signal }}') AS num_positive
    FROM {{ params.pipeline_id }}_versioned.main
    WHERE is_deleted IS FALSE AND report_ts_nominal_end IS NULL
      AND geo_type = '{{ params.geo_res }}'
      AND signal IN ('{{ params.tests_signal }}', '{{ params.positive_signal }}')
      AND time_value >= (SELECT MIN(time_value) FROM target_dates) - INTERVAL '{{ params.pool_window_days }} days'
      AND time_value <= (SELECT MAX(time_value) FROM target_dates)
      -- Affected dates come from today_counts, which holds this run's newer counts.
      AND time_value NOT IN (SELECT DISTINCT time_value FROM today_counts)
    GROUP BY geo_value, age_group, time_value
),
combined AS (
    SELECT geo_value, age_group, time_value, num_tests, num_positive FROM today_counts
    UNION ALL
    SELECT geo_value, age_group, time_value, num_tests, num_positive FROM history_counts
),
pooled AS (
    -- One row per (series, target date) whose calendar window
    -- [time_value - pool_window_days, time_value] holds any data, including
    -- dates where the series itself has no row. That matches legacy's
    -- data_tools.fill_dates, which zero-fills missing days before pooling,
    -- and this repo's shared smoother (docs/SMOOTHING.md), which also emits
    -- gap days within window reach.
    --
    -- The window is calendar-bounded, not row-counted: real drops carry
    -- backdated stragglers, so a partition's dates are gappy, and a
    -- row-count window would pool more than POOL_DAYS real days (see
    -- INDICATOR_ANALYSIS_SUMMARY.md's 2026-09-04 backfill entry).
    SELECT combined.geo_value, combined.age_group, target_dates.time_value,
        SUM(combined.num_tests) AS pooled_tests,
        SUM(combined.num_positive) AS pooled_positive
    FROM target_dates
    JOIN combined
        ON combined.time_value BETWEEN target_dates.time_value - {{ params.pool_window_days }} AND target_dates.time_value
    GROUP BY combined.geo_value, combined.age_group, target_dates.time_value
)
INSERT INTO {{ params.pipeline_id }}.{{ params.long_table_name }} (signal, geo_type, geo_value, age_group, fill_method, delphi_derived, time_value, value)
SELECT '{{ params.smoothed_signal }}', '{{ params.geo_res }}', geo_value, age_group, 'source', TRUE, time_value,  -- pooled over a trailing window, so derived
       100.0 * (pooled_positive + 0.5) / (pooled_tests + 1)
FROM pooled
WHERE pooled_tests IS NOT NULL AND pooled_tests >= {{ params.min_obs }};
