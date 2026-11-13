-- Insert the pipeline run record and return the metadata needed by subsequent
-- ingest steps.
--
-- Returns a single row:
--   (is_latest INT, current_pipeline_id BIGINT, next_pipeline_ts TIMESTAMP)
--
-- report_ts_actual is the file's pull stamp, the same value the versioned rows
-- get. started_at is the ingest start; run_versioning_ingest sets finished_at
-- when the ingest commits (docs/REPORT_TIME.md).
--
-- CTE snapshot semantics ensure is_latest_cte reads the pre-INSERT state of
-- pipeline_runs, which is what we want for the is_patch calculation.
-- next_pipeline only looks for report_ts_nominal > current, so the newly
-- inserted row never appears there regardless.
--
-- is_latest is determined in two stages:
-- - First check pipeline_runs if current report_ts_nominal >= every prior recorded
--   pipeline_run. If so, is_latest=1, if not, do the next check.
-- - Quickly scan the versioning table for a single row with a similar key to
--   current file with report_ts_nominal > current. If none do, then we know
--   previous pipeline_runs inserted disjoint keys and so can use the fast
--   open-versions path instead of the expensive LATERAL seek. This is often the
--   case in NWSS, which inserts disjoint sets of files into the same
--   versioning table.
--
-- Shared advisory lock - concurrent ingests share freely. This is in contrast to
-- DDL in initialize.sql, which is exclusive.
SELECT pg_advisory_xact_lock_shared(hashtext('delphi_versioning_initialize'));

WITH
is_latest_cte AS (
    SELECT
        CASE WHEN COALESCE(max(report_ts_nominal), '01/01/1950'::timestamp) <= '{{ params.report_ts_nominal }}'::timestamp
        THEN 1 ELSE 0 END AS is_latest
    FROM {{ params.pipeline_run_schema }}.pipeline_runs
    WHERE dag_name = '{{ params.dag_schema }}'
      AND version_table_name = '{{ params.version_table_name }}'
),
has_later_rows AS (
    -- Stage 2 key-overlap check: skip entirely (return FALSE) when Stage 1
    -- already says is_latest=1 so we never touch the versioned table.
    SELECT CASE
        WHEN is_latest_cte.is_latest = 1 THEN FALSE
        ELSE (
            SELECT EXISTS (
                SELECT 1
                FROM {{ params.dag_schema }}.{{ params.source_table_name }} AS s
                INNER JOIN {{ params.dag_schema }}_versioned.{{ params.version_table_name }} AS v
                ON
                    {% for key in params.primary_keys -%}
                        v.{{ key }} = s.{{ key }} AND
                    {% endfor -%}
                    v.report_ts_nominal_start > '{{ params.report_ts_nominal }}'::timestamp
                LIMIT 1
            )
        )
    END AS has_later
    FROM is_latest_cte
),
inserted AS (
    INSERT INTO {{ params.pipeline_run_schema }}.pipeline_runs
        (report_ts_nominal, report_ts_actual, started_at, dag_name, version_table_name, dag_run_id, raw_file_name, is_patch, userid, comments)
    SELECT
        '{{ params.report_ts_nominal }}'::timestamp,
        '{{ params.report_ts_actual }}'::timestamp,
        now() AT TIME ZONE 'UTC',
        '{{ params.dag_schema }}',
        '{{ params.version_table_name }}',
        '{{ params.dag_run_id }}',
        '{{ params.raw_file_name }}',
        CASE WHEN is_latest_cte.is_latest = 0 AND has_later_rows.has_later THEN TRUE ELSE FALSE END,
        '{{ params.userid }}',
        '{{ params.version_history_comment }}'
    FROM is_latest_cte, has_later_rows
    RETURNING pipeline_run_id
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
    -- Effective is_latest: 0 only when there are actual later rows for the
    -- source keys (has_later=TRUE). Both in-order runs and out-of-order runs
    -- with disjoint keys return 1 and take the fast open-versions path.
    CASE WHEN has_later_rows.has_later THEN 0 ELSE 1 END AS is_latest,
    inserted.pipeline_run_id AS current_pipeline_id,
    next_pipeline.report_ts_nominal AS next_pipeline_ts
FROM is_latest_cte, inserted, has_later_rows
LEFT JOIN next_pipeline ON TRUE;
