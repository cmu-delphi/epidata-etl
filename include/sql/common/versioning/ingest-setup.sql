-- Insert the pipeline run record and return the metadata needed by subsequent
-- ingest steps.
--
-- Returns a single row:
--   (is_latest INT, current_pipeline_id BIGINT, current_pipeline_ts TIMESTAMP, next_pipeline_ts TIMESTAMP)
--
-- CTE snapshot semantics ensure is_latest_cte reads the pre-INSERT state of
-- pipeline_runs, which is what we want for the is_patch calculation.
-- next_pipeline only looks for report_ts_nominal > current, so the newly
-- inserted row never appears there regardless.

-- Serialize against concurrent initialize.sql runs (same lock, same hash).
-- initialize.sql takes AccessExclusiveLock on pipeline_runs via CREATE TABLE IF NOT EXISTS;
-- without this, an ingest INSERT can deadlock with a concurrent first-run setup.
SELECT pg_advisory_xact_lock(hashtext('delphi_versioning_initialize'));

WITH
is_latest_cte AS (
    SELECT
        CASE WHEN COALESCE(max(report_ts_nominal), '01/01/1950'::timestamp) <= '{{ params.report_ts_nominal }}'::timestamp
        THEN 1 ELSE 0 END AS is_latest
    FROM {{ params.pipeline_run_schema }}.pipeline_runs
    WHERE dag_name = '{{ params.dag_schema }}'
      AND version_table_name = '{{ params.version_table_name }}'
),
inserted AS (
    INSERT INTO {{ params.pipeline_run_schema }}.pipeline_runs
        (report_ts_nominal, report_ts_actual, dag_name, version_table_name, dag_run_id, raw_file_name, is_patch, userid, comments)
    SELECT
        '{{ params.report_ts_nominal }}'::timestamp,
        '{{ params.report_ts_actual }}'::timestamp,
        '{{ params.dag_schema }}',
        '{{ params.version_table_name }}',
        '{{ params.dag_run_id }}',
        '{{ params.raw_file_name }}',
        CASE WHEN is_latest = 0 THEN TRUE ELSE FALSE END,
        '{{ params.userid }}',
        '{{ params.version_history_comment }}'
    FROM is_latest_cte
    RETURNING pipeline_run_id, report_ts_actual
),
next_pipeline AS (
    SELECT report_ts_nominal
    FROM {{ params.pipeline_run_schema }}.pipeline_runs
    WHERE dag_name = '{{ params.dag_schema }}'
      AND version_table_name = '{{ params.version_table_name }}'
      AND report_ts_nominal > '{{ params.report_ts_nominal }}'::timestamp
    ORDER BY report_ts_nominal ASC, report_ts_actual DESC
    LIMIT 1
)
SELECT
    is_latest_cte.is_latest,
    inserted.pipeline_run_id AS current_pipeline_id,
    inserted.report_ts_actual AS current_pipeline_ts,
    next_pipeline.report_ts_nominal AS next_pipeline_ts
FROM is_latest_cte, inserted
LEFT JOIN next_pipeline ON TRUE;
