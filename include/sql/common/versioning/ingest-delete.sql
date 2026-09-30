-- Mark rows as deleted that were present in the previous snapshot but are absent
-- from the current source data. Written for patch inserts (is_latest == 0 in Python).
--
-- NOT WIRED IN: run_versioning_ingest (dags/common/pipeline/task_groups/versioning.py)
-- skips this step; it is slow and untested, and sequential backfills don't need it.
-- TODO: review and test before enabling.
--
-- Jinja parameters:
--   dag_schema, version_table_name, source_table_name, primary_keys, value_columns
--   current_pipeline_id, report_ts_nominal

WITH delete_me AS (
    SELECT
    {% for key in params.primary_keys -%}
        v.{{ key }},
    {% endfor -%}
    v.report_ts_nominal_start
    FROM {{ params.dag_schema }}_versioned.{{ params.version_table_name }} AS v
        LEFT OUTER JOIN {{ params.dag_schema }}.{{ params.source_table_name }} AS r ON
        {% for key in params.primary_keys -%}
            r.{{ key }} = v.{{ key }} AND
        {% endfor -%}
        v.report_ts_nominal_start = '{{ params.report_ts_nominal }}'::timestamp
    WHERE
    -- row present in old version is missing from raw data
    {% for value_col in params.value_columns -%}
        r.{{ value_col }} IS NULL AND
    {% endfor -%}
    -- only delete things in the version that we're patching
    v.report_ts_nominal_start = '{{ params.report_ts_nominal }}'::timestamp AND
    -- only delete things which were last updated in a previous version
    v.pipeline_run_id < {{ params.current_pipeline_id }}
)
UPDATE {{ params.dag_schema }}_versioned.{{ params.version_table_name }} AS main
SET
    pipeline_run_id = {{ params.current_pipeline_id }},
    is_deleted = TRUE
FROM delete_me
WHERE
    {% for key in params.primary_keys -%}
        main.{{ key }} = delete_me.{{ key }} AND
    {% endfor -%}
    main.report_ts_nominal_start = delete_me.report_ts_nominal_start;
