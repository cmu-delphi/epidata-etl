-- Trim a counts table to the publication window, after smoothing.
--
-- normalize keeps WARMUP_DAYS more history than we publish, because a row needs
-- the days before it to be smoothed. Those warmup rows have now served their
-- purpose as smoothing inputs, so they are dropped here rather than published:
-- their own smoothing windows are truncated, and publishing them would make each
-- time_value revise itself as the window slid past. See constants.py.
--
-- Applied to the raw and smoothed counts alike, so a signal and its _7dav
-- sibling cover the same time range.
DELETE FROM {{ params.source }}.{{ params.table_name }}
WHERE time_value < '{{ params.report_ts_nominal }}'::date - INTERVAL '{{ params.publish_window_days }} days';

ANALYZE {{ params.source }}.{{ params.table_name }};
