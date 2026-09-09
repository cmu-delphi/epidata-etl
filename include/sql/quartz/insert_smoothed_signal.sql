-- Smoothed pct_positive for one geo_res, across every age_group at once, for
-- geo levels with no parent to borrow from (nation/hhs/state) -- see
-- insert_smoothed_signal_county.sql for the borrowing variant.
--
-- Ported from quartz_covidtest's data_tools.smoothed_positive_prop (no-parent
-- branch): pool num_tests/num_positive over a trailing POOL_DAYS window per
-- (geo_value, age_group) -- age_group rides along through every CTE as an
-- extra grouping/partition key, same shape as geo_value, since it's a row
-- dimension now rather than a signal-name suffix -- then apply the same
-- Jeffreys correction as the raw signal. "Today"'s counts come from this
-- run's own staging table; the rest of the window is read back from
-- already-versioned history, since quartz data arrives one day at a time
-- (see INDICATOR_ANALYSIS_SUMMARY.md's "why read from the versioned table"
-- note).
WITH today_counts AS (
    -- Restricted to today_date even though from_table_name can now span
    -- several affected dates in one run (raw_records accumulation) -- see
    -- insert_all_signals' today_date docstring for why this stays
    -- single-date for now.
    SELECT geo_value, age_group, time_value, num_tests, num_positive
    FROM {{ params.pipeline_id }}.{{ params.from_table_name }}
    WHERE time_value = '{{ params.today_date }}'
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
      AND time_value >= (SELECT MIN(time_value) FROM today_counts) - INTERVAL '{{ params.pool_window_days }} days'
      AND time_value < (SELECT MIN(time_value) FROM today_counts)
    GROUP BY geo_value, age_group, time_value
),
combined AS (
    SELECT geo_value, age_group, time_value, num_tests, num_positive FROM today_counts
    UNION ALL
    SELECT geo_value, age_group, time_value, num_tests, num_positive FROM history_counts
),
pooled AS (
    -- RANGE, not ROWS: this must be a calendar-date-bounded window, not a
    -- row-count one. combined isn't one clean daily sequence -- real drops
    -- carry backdated stragglers (confirmed: one drop's own time_values
    -- spanned two calendar months), so a ROWS-based "N preceding" silently
    -- pools far more than N real days whenever a partition's dates are
    -- gappy. RANGE BETWEEN INTERVAL '{days} days' PRECEDING AND CURRENT ROW
    -- is the direct SQL equivalent of the parity notebook's own
    -- rolling_sum_by(window_size="6d", closed="both") fix for the identical
    -- bug -- see INDICATOR_ANALYSIS_SUMMARY.md's 2026-09-04 backfill entry,
    -- confirmed there with real numbers (57 pooled tests via ROWS vs the
    -- correct 51 via RANGE, for the same published row).
    SELECT geo_value, age_group, time_value,
        SUM(num_tests) OVER w AS pooled_tests,
        SUM(num_positive) OVER w AS pooled_positive
    FROM combined
    WINDOW w AS (PARTITION BY geo_value, age_group ORDER BY time_value RANGE BETWEEN INTERVAL '{{ params.pool_window_days }} days' PRECEDING AND CURRENT ROW)
)
INSERT INTO {{ params.pipeline_id }}.{{ params.long_table_name }} (signal, geo_type, geo_value, age_group, fill_method, time_value, value)
SELECT '{{ params.smoothed_signal }}', '{{ params.geo_res }}', pooled.geo_value, pooled.age_group, 'source', pooled.time_value,
       100.0 * (pooled_positive + 0.5) / (pooled_tests + 1)
FROM pooled
-- only emit for the day(s) actually present in this run's own staging table --
-- older days in the window were already (or will be) inserted by the runs
-- that first saw them as "today".
JOIN today_counts USING (geo_value, age_group, time_value)
WHERE pooled_tests IS NOT NULL AND pooled_tests >= {{ params.min_obs }};
