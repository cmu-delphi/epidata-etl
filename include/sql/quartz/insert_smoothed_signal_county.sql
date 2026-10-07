-- Smoothed pct_positive for county level, across every age_group at once,
-- WITH geographic borrowing from the parent state when undersampled -- the
-- one geo level in this first pass that borrows (see BORROWING_GEO_LEVELS in
-- constants.py). age_group rides along through every CTE and join as an
-- extra grouping/partition/join key, same shape as geo_value, since it's a
-- row dimension now rather than a signal-name suffix (borrowing is computed
-- independently per age_group -- a county's "total" borrow_prop is unrelated
-- to its "age_0_4" borrow_prop).
--
-- Ported from quartz_covidtest's data_tools.smoothed_positive_prop (parent
-- branch) + _geographical_pooling + geo_maps.add_parent_state. This is the
-- most intricate piece of this port and the least exercised by synthetic
-- data -- treat it as the top candidate for review once real data exists.
--
-- Re-smooths every date whose window holds an affected date -- see
-- insert_smoothed_signal.sql's target_dates CTE.
WITH county_today AS (
    SELECT geo_value, age_group, time_value, num_tests, num_positive
    FROM {{ params.pipeline_id }}.{{ params.from_table_name }}
),
target_dates AS (
    SELECT DISTINCT (affected.time_value + offset_days)::date AS time_value
    FROM (SELECT DISTINCT time_value FROM county_today) affected,
        generate_series(0, {{ params.pool_window_days }}) offset_days
    WHERE affected.time_value + offset_days <= (SELECT MAX(time_value) FROM county_today)
),
county_history AS (
    -- Read main's own open rows, not the main_latest matview -- see
    -- INDICATOR_ANALYSIS_SUMMARY.md's "why read from main, not main_latest"
    -- note and insert_smoothed_signal.sql's history_counts CTE.
    SELECT geo_value, age_group, time_value,
        MAX(value) FILTER (WHERE signal = '{{ params.tests_signal }}') AS num_tests,
        MAX(value) FILTER (WHERE signal = '{{ params.positive_signal }}') AS num_positive
    FROM {{ params.pipeline_id }}_versioned.main
    WHERE is_deleted IS FALSE AND report_ts_nominal_end IS NULL
      AND geo_type = 'county' AND signal IN ('{{ params.tests_signal }}', '{{ params.positive_signal }}')
      AND time_value >= (SELECT MIN(time_value) FROM target_dates) - INTERVAL '{{ params.pool_window_days }} days'
      AND time_value <= (SELECT MAX(time_value) FROM target_dates)
      AND time_value NOT IN (SELECT DISTINCT time_value FROM county_today)
    GROUP BY geo_value, age_group, time_value
),
county_combined AS (
    SELECT geo_value, age_group, time_value, num_tests, num_positive FROM county_today
    UNION ALL
    SELECT geo_value, age_group, time_value, num_tests, num_positive FROM county_history
),
county_pooled AS (
    -- RANGE, not ROWS -- see insert_smoothed_signal.sql's pooled CTE for why
    -- (calendar-date-bounded window; real drops carry backdated stragglers,
    -- so a row-count window silently over-pools whenever a partition's
    -- dates are gappy).
    SELECT geo_value, age_group, time_value,
        SUM(num_tests) OVER w AS pooled_tests,
        SUM(num_positive) OVER w AS pooled_positive
    FROM county_combined
    WINDOW w AS (PARTITION BY geo_value, age_group ORDER BY time_value RANGE BETWEEN INTERVAL '{{ params.pool_window_days }} days' PRECEDING AND CURRENT ROW)
),
-- Parent state per county: whichever state receives the largest population
-- share of this county's own zips (ported from geo_maps.add_parent_state;
-- for a plain county -- not an MSA/HRR -- this is almost always just "the
-- county's own state", but computed generically via the zip crosswalk so the
-- same query form extends to msa/hrr later). Not age-dependent -- one parent
-- state per county, shared across every age_group.
parent_state AS (
    SELECT DISTINCT ON (cw_county.to_val)
        cw_county.to_val AS county_fips,
        cw_state.to_val AS state_id
    FROM {{ params.crosswalk_table_name }}_pairs cw_county
    JOIN {{ params.crosswalk_table_name }}_pairs cw_state
        ON cw_county.from_val = cw_state.from_val AND cw_state.from_type = 'zip' AND cw_state.to_type = 'state'
    WHERE cw_county.from_type = 'zip' AND cw_county.to_type = 'county'
    ORDER BY cw_county.to_val, cw_state.pop DESC
),
state_today AS (
    SELECT geo_value AS state_id, age_group, time_value, num_tests, num_positive
    FROM {{ params.pipeline_id }}.{{ params.state_staging_table }}
),
state_history AS (
    -- Same reasoning as county_history above.
    SELECT geo_value AS state_id, age_group, time_value,
        MAX(value) FILTER (WHERE signal = '{{ params.tests_signal }}') AS num_tests,
        MAX(value) FILTER (WHERE signal = '{{ params.positive_signal }}') AS num_positive
    FROM {{ params.pipeline_id }}_versioned.main
    WHERE is_deleted IS FALSE AND report_ts_nominal_end IS NULL
      AND geo_type = 'state' AND signal IN ('{{ params.tests_signal }}', '{{ params.positive_signal }}')
      AND time_value >= (SELECT MIN(time_value) FROM target_dates) - INTERVAL '{{ params.pool_window_days }} days'
      AND time_value <= (SELECT MAX(time_value) FROM target_dates)
      AND time_value NOT IN (SELECT DISTINCT time_value FROM state_today)
    GROUP BY geo_value, age_group, time_value
),
state_combined AS (
    SELECT state_id, age_group, time_value, num_tests, num_positive FROM state_today
    UNION ALL
    SELECT state_id, age_group, time_value, num_tests, num_positive FROM state_history
),
state_pooled AS (
    -- RANGE, not ROWS -- same reasoning as county_pooled above.
    SELECT state_id, age_group, time_value,
        SUM(num_tests) OVER w AS pooled_tests,
        SUM(num_positive) OVER w AS pooled_positive
    FROM state_combined
    WINDOW w AS (PARTITION BY state_id, age_group ORDER BY time_value RANGE BETWEEN INTERVAL '{{ params.pool_window_days }} days' PRECEDING AND CURRENT ROW)
),
borrowed AS (
    SELECT
        cp.geo_value, cp.age_group, cp.time_value, cp.pooled_tests, cp.pooled_positive,
        sp.pooled_tests AS parent_tests, sp.pooled_positive AS parent_positive,
        -- borrow_tests = min(max(min_obs - own_tests, 0), own_tests) --
        -- capped by the county's own pooled count, not just the shortfall to
        -- min_obs (this cap is exactly as implemented upstream, not a
        -- simplification -- see data_tools._geographical_pooling).
        CASE
            WHEN cp.pooled_tests IS NULL OR cp.pooled_tests = 0 OR sp.pooled_tests IS NULL OR sp.pooled_tests = 0 THEN 0
            ELSE LEAST(LEAST(GREATEST({{ params.min_obs }} - cp.pooled_tests, 0), cp.pooled_tests) / sp.pooled_tests, 1)
        END AS borrow_prop
    FROM county_pooled cp
    JOIN target_dates td ON td.time_value = cp.time_value
    LEFT JOIN parent_state ps ON ps.county_fips = cp.geo_value
    LEFT JOIN state_pooled sp ON sp.state_id = ps.state_id AND sp.age_group = cp.age_group AND sp.time_value = cp.time_value
),
final_pooled AS (
    SELECT
        geo_value, age_group, time_value,
        pooled_tests + COALESCE(borrow_prop, 0) * COALESCE(parent_tests, 0) AS tests,
        pooled_positive + COALESCE(borrow_prop, 0) * COALESCE(parent_positive, 0) AS positive
    FROM borrowed
)
INSERT INTO {{ params.pipeline_id }}.{{ params.long_table_name }} (signal, geo_type, geo_value, age_group, fill_method, time_value, value)
SELECT '{{ params.smoothed_signal }}', 'county', geo_value, age_group, 'source', time_value,
       100.0 * (positive + 0.5) / (tests + 1)
FROM final_pooled
WHERE tests IS NOT NULL AND tests >= {{ params.min_obs }};
