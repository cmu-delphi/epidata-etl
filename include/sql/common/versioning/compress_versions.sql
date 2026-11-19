-- Rebuild the version chains of a versioned table (or of one signal in it) from
-- the version starts and values alone, as a clean in-order ingest would have
-- written them. Run by `etl compress-versions apply`; `etl compress-versions estimate` sizes it.
--
-- Why: an ingest whose next_pipeline_ts pointed at an orphaned pipeline_runs row
-- (see _check_versioning_ledger in dags/common/pipeline/task_groups/versioning.py)
-- inserted every row already closed. The next ingest then found no open row,
-- so it inserted a new row without comparing values. Every run that had a key
-- wrote a row for it, so the starts and values are a full log, but the ends are
-- wrong: equal adjacent rows, gaps, closed last rows and overlapping rows.
--
-- Per key, ordered by report_ts_nominal_start:
-- 1. A row whose values equal the row before it is deleted.
-- 2. Each kept row ends where the next kept row starts. The last kept row is open.
-- 3. A kept row whose end changes to a timestamp takes pipeline_run_id and
--    report_ts_actual from the run that closes it, as the ingest UPDATE does: the
--    latest finished run with report_ts_nominal at or before the new end (the rule
--    clip.sql uses). A kept row whose end does not change, or that becomes open,
--    keeps both. The run is looked up because a stored pipeline_run_id is the run
--    that last closed the row, not the run that wrote it.
--
-- Values are equal when they are exactly equal, or both NULL or NaN. The ingest
-- value_tolerance is not applied, so rows that differ by less than it are kept.
--
-- Audit triggers are disabled, so the audit table is not changed.
-- Rows with is_deleted = TRUE stop the run: this logic does not handle them.
-- With dry_run, it computes the counts but changes nothing, and takes no lock.
-- Without dry_run, it records the signal and its counts in table_operations.
-- Afterwards, rebuild the table's metadata tables (refresh_metadata_tables DAG)
-- and VACUUM (ANALYZE) the table.
--
-- Returns one row: rows_in_scope, kept, deleted, updated.
--
-- Jinja parameters:
--   table               schema-qualified versioned table
--   dag_schema, version_table_name, pipeline_run_schema   find the table's runs
--   key_columns         primary key columns, without report_ts_nominal_start and is_deleted
--   value_columns       {column: is_float}
--   signal              limit to this signal; None for the whole table
--   dry_run
--   userid              who ran it, for table_operations

{% set table = params.table -%}
{% set runs = params.pipeline_run_schema ~ '.pipeline_runs' -%}
{% set operations = params.pipeline_run_schema ~ '.table_operations' -%}
{% set signal_literal = "'" ~ (params.signal | replace("'", "''")) ~ "'" if params.signal is not none else 'NULL' -%}
{% set keys = params.key_columns | join(', ') -%}
{% import 'compress_versions_macros.sql' as macros -%}

SET LOCAL statement_timeout = 0;
SET LOCAL work_mem = '1GB';

{% if not params.dry_run -%}
-- Block concurrent ingests until the transaction ends. Reads continue.
LOCK TABLE {{ table }} IN SHARE ROW EXCLUSIVE MODE;
{% endif -%}

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM {{ table }} WHERE {{ macros.in_scope(params.signal) }} AND is_deleted) THEN
        RAISE EXCEPTION '{{ table }}: rows with is_deleted = TRUE in scope; compress-versions does not handle them';
    END IF;
END $$;

-- Every row in scope, marked keep when its values differ from the row before it.
CREATE TEMP TABLE compress_rows ON COMMIT DROP AS
SELECT
    row_tableoid,
    row_ctid,
    {{ keys }},
    report_ts_nominal_start,
    pipeline_run_id,
    report_ts_actual,
    report_ts_nominal_end,
    (is_first OR NOT ({{ macros.same_values(params.value_columns, '', 'prev_') }})) AS keep
FROM (
    SELECT
        tableoid AS row_tableoid,
        ctid AS row_ctid,
        {{ keys }},
        report_ts_nominal_start,
        report_ts_nominal_end,
        pipeline_run_id,
        report_ts_actual,
        {% for column in params.value_columns -%}
        {{ column }},
        lag({{ column }}) OVER key_versions AS prev_{{ column }},
        {% endfor -%}
        row_number() OVER key_versions = 1 AS is_first
    FROM {{ table }}
    WHERE {{ macros.in_scope(params.signal) }}
    WINDOW key_versions AS (PARTITION BY {{ keys }} ORDER BY report_ts_nominal_start)
) AS with_previous;

-- The kept rows with their rebuilt end.
CREATE TEMP TABLE compress_next ON COMMIT DROP AS
SELECT
    row_tableoid,
    row_ctid,
    report_ts_nominal_end AS old_end,
    lead(report_ts_nominal_start) OVER kept_versions AS new_end,
    pipeline_run_id,
    report_ts_actual
FROM compress_rows
WHERE keep
WINDOW kept_versions AS (PARTITION BY {{ keys }} ORDER BY report_ts_nominal_start);

-- The closing run of each new end, looked up once per distinct end.
CREATE TEMP TABLE compress_closers ON COMMIT DROP AS
SELECT ends.new_end, closer.pipeline_run_id, closer.report_ts_actual
FROM (
    SELECT DISTINCT new_end FROM compress_next
    WHERE new_end IS NOT NULL AND new_end IS DISTINCT FROM old_end
) AS ends
LEFT JOIN LATERAL (
    SELECT pipeline_run_id, report_ts_actual FROM {{ runs }}
    WHERE dag_name = '{{ params.dag_schema }}' AND version_table_name = '{{ params.version_table_name }}'
      AND report_ts_nominal <= ends.new_end AND finished_at IS NOT NULL
    ORDER BY report_ts_nominal DESC, pipeline_run_id DESC
    LIMIT 1
) AS closer ON TRUE;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM compress_closers WHERE pipeline_run_id IS NULL) THEN
        RAISE EXCEPTION '{{ table }}: a new end has no finished run at or before it in {{ runs }}';
    END IF;
END $$;

CREATE TEMP TABLE compress_kept ON COMMIT DROP AS
SELECT
    next_row.row_tableoid,
    next_row.row_ctid,
    next_row.new_end,
    coalesce(closer.pipeline_run_id, next_row.pipeline_run_id) AS new_pipeline_run_id,
    coalesce(closer.report_ts_actual, next_row.report_ts_actual) AS new_report_ts_actual,
    next_row.new_end IS DISTINCT FROM next_row.old_end AS changed
FROM compress_next AS next_row
LEFT JOIN compress_closers AS closer
    ON closer.new_end = next_row.new_end AND next_row.new_end IS DISTINCT FROM next_row.old_end;

{% if not params.dry_run -%}
-- TRIGGER USER, not ALL: the FK system triggers need superuser to disable.
-- Include the partitions, since the audit triggers are cloned onto each one.
DO $$
DECLARE
    part REGCLASS;
BEGIN
    FOR part IN SELECT '{{ table }}'::regclass UNION SELECT relid FROM pg_partition_tree('{{ table }}'::regclass) LOOP
        EXECUTE format('ALTER TABLE %s DISABLE TRIGGER USER', part);
    END LOOP;
END $$;

-- The scope filter lets the planner read only the signal's rows before the ctid join.
DELETE FROM {{ table }} AS target
USING compress_rows AS dropped
WHERE {{ macros.in_scope(params.signal, 'target.') }}
  AND target.tableoid = dropped.row_tableoid
  AND target.ctid = dropped.row_ctid
  AND NOT dropped.keep;

UPDATE {{ table }} AS target
SET report_ts_nominal_end = kept.new_end,
    pipeline_run_id = kept.new_pipeline_run_id,
    report_ts_actual = kept.new_report_ts_actual
FROM compress_kept AS kept
WHERE {{ macros.in_scope(params.signal, 'target.') }}
  AND target.tableoid = kept.row_tableoid
  AND target.ctid = kept.row_ctid
  AND kept.changed;

DO $$
DECLARE
    part REGCLASS;
BEGIN
    FOR part IN SELECT '{{ table }}'::regclass UNION SELECT relid FROM pg_partition_tree('{{ table }}'::regclass) LOOP
        EXECUTE format('ALTER TABLE %s ENABLE TRIGGER USER', part);
    END LOOP;
END $$;

INSERT INTO {{ operations }} (operation, dag_schema, version_table_name, params, counts, userid, started_at, finished_at)
SELECT
    'compress_versions', '{{ params.dag_schema }}', '{{ params.version_table_name }}',
    jsonb_build_object('signal', {{ signal_literal }}::text),
    jsonb_build_object(
        'rows_in_scope', (SELECT count(*) FROM compress_rows),
        'kept', (SELECT count(*) FROM compress_kept),
        'deleted', (SELECT count(*) FROM compress_rows WHERE NOT keep),
        'updated', (SELECT count(*) FROM compress_kept WHERE changed)
    ),
    '{{ params.userid | replace("'", "''") }}',
    now() AT TIME ZONE 'UTC', clock_timestamp() AT TIME ZONE 'UTC';
{% endif -%}

SELECT
    (SELECT count(*) FROM compress_rows) AS rows_in_scope,
    (SELECT count(*) FROM compress_kept) AS kept,
    (SELECT count(*) FROM compress_rows WHERE NOT keep) AS deleted,
    (SELECT count(*) FROM compress_kept WHERE changed) AS updated;
