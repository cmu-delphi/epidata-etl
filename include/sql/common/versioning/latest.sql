-- Maintain the latest table of a versioned table: one row per key with its
-- current value. The API serves `latest` snapshots from it.
--
-- Each row matches the open row of its key in the versioned table, without
-- the interval columns.
--
-- Three modes (latest_mode):
-- * upsert (default): for in-order ingests (next_pipeline_ts IS NULL). Upsert
--   the source table. A key changes only if a value differs from the stored
--   value by more than the tolerance, with the same test as ingest-enrich.sql.
--   Unchanged keys keep their old report_ts_nominal_start. Keys that are not
--   in the source stay as they are. Runs and commits in its own transaction
--   before the versioned ingest, so latest data is available before the slow
--   UPDATE/INSERT of the versioned table finishes.
-- * patch: for out-of-order ingests. These do not change current values, but
--   a split of an open row (split_right, split_middle with t3 NULL) restores
--   the old value in a new open row that starts at t2p. Copy that start to the
--   latest table. Reads `_enriched`, so it runs in the versioned ingest
--   transaction.
-- * rebuild: delete all rows and repopulate from the open rows of the
--   versioned table.
--   clip.sql (step 5) and reconcile-dead-runs.sql also copy open rows into
--   the latest table. If you change the open-row filter, change it there too.
--
-- Jinja parameters:
--   dag_schema, version_table_name, source_table_name, column_types, primary_keys
--   value_columns, value_changed_sql (from value_changed_sql() in versioning_ingest.py)
--   report_ts_nominal, report_ts_actual, current_pipeline_id
--   time_window_column, time_window_days
--   latest_mode (optional, default upsert)

{% set table = params.dag_schema ~ '_versioned.' ~ params.version_table_name -%}
{% set latest = params.dag_schema ~ '_versioned.latest_' ~ params.version_table_name -%}
{% set columns = params.column_types.keys() | list -%}
{% set mode = params.latest_mode | default('upsert') -%}

{% if mode == 'rebuild' -%}
-- DELETE, not TRUNCATE: TRUNCATE takes an ACCESS EXCLUSIVE lock and blocks readers.
DELETE FROM {{ latest }};

INSERT INTO {{ latest }} (report_ts_nominal_start, {{ columns | join(", ") }}, pipeline_run_id, report_ts_actual)
SELECT report_ts_nominal_start, {{ columns | join(", ") }}, pipeline_run_id, report_ts_actual
FROM {{ table }}
WHERE report_ts_nominal_end IS NULL
  AND NOT is_deleted;
{% elif mode == 'patch' -%}
UPDATE {{ latest }} AS stored
SET
    report_ts_nominal_start = e.t2p,
    pipeline_run_id = e.pipeline_run_id,
    report_ts_actual = e.current_report_ts_actual
FROM _enriched AS e
WHERE e.case_type IN ('split_right', 'split_middle')
  AND e.t3 IS NULL
  {% for key in params.primary_keys -%}
  AND stored.{{ key }} IS NOT DISTINCT FROM e.{{ key }}
  {% endfor -%};
{% else -%}
ANALYZE {{ params.dag_schema }}.{{ params.source_table_name }};

INSERT INTO {{ latest }} AS stored (report_ts_nominal_start, {{ columns | join(", ") }}, pipeline_run_id, report_ts_actual)
SELECT
    '{{ params.report_ts_nominal }}'::timestamp,
    {% for column in columns -%}
        r.{{ column }},
    {% endfor -%}
    {{ params.current_pipeline_id }},
    '{{ params.report_ts_actual }}'::timestamp
FROM {{ params.dag_schema }}.{{ params.source_table_name }} AS r
{% if params.time_window_days >= 0 -%}
WHERE r.{{ params.time_window_column }} >= '{{ params.report_ts_nominal }}'::date - INTERVAL '{{ params.time_window_days }} days'
{% endif -%}
ON CONFLICT ({{ params.primary_keys | join(", ") }}) DO UPDATE SET
    report_ts_nominal_start = EXCLUDED.report_ts_nominal_start,
    {% for value_col in params.value_columns -%}
        {{ value_col }} = EXCLUDED.{{ value_col }},
    {% endfor -%}
    pipeline_run_id = EXCLUDED.pipeline_run_id,
    report_ts_actual = EXCLUDED.report_ts_actual
-- Skip unchanged keys; they keep their report_ts_nominal_start and make no dead tuples.
WHERE {{ params.value_changed_sql }};
{% endif -%}
