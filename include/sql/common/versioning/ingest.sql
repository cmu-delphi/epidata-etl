-- This script handles inserting data into our main versioning table (audit
-- table is updated via triggers). See here for a high-level overview:
-- https://github.com/cmu-delphi/epidata-etl/wiki/Versioning-Usage-and-Internals
--
-- This is a Jinja2 template that renders to a PL/pgSQL function definition.
-- The function performs all versioning steps and returns timing/row count
-- metrics for each step.
--
-- Jinja renders the schema-dependent structure (column names, table names,
-- tolerances) at function creation time. Runtime values (timestamps, filenames)
-- are passed as function parameters on each call, avoiding re-compilation.
--
-- Jinja parameters (baked in at function creation):
-- * pipeline_run_schema, dag_schema, version_table_name, source_table_name
-- * primary_keys, all_columns, column_types, value_columns
-- * value_tolerance, add_versioning_debug_comments
--
-- Function parameters (passed per call):
-- * p_report_ts_nominal, p_report_ts_actual
-- * p_raw_file_name, p_userid, p_version_history_comment
--
-- Expectations:
-- * Source table already exists at dag_schema.source_table_name
-- * Make sure the report_ts_nominal has been rounded to the DAG-appropriate
--   resolution, i.e. for daily DAGs, round it to the start of the day, for hourly
--   DAGs, round it to the start of the hour, for weekly DAGs, round it to the
--   start of the week, etc. You don't need to round report_ts_actual.

CREATE OR REPLACE FUNCTION {{ params.dag_schema }}_versioned.versioned_table_insert_{{ params.version_table_name }}(
    p_report_ts_nominal TIMESTAMP,
    p_report_ts_actual TIMESTAMP,
    p_raw_file_name TEXT,
    p_userid TEXT,
    p_version_history_comment TEXT,
    p_dag_run_id TEXT
)
RETURNS TABLE(step_name TEXT, duration_ms DOUBLE PRECISION, row_count BIGINT)
LANGUAGE plpgsql
-- JIT takes too long during testing, so disable it.
{% if params.debug_versioning | default(False) -%}
SET jit = off
{% endif -%}
AS $fn$
DECLARE
    _t TIMESTAMPTZ;
    _rc BIGINT;
BEGIN
    DROP TABLE IF EXISTS is_latest, current_pipeline, next_pipeline, previous_version, enriched_raw_table;

    -- =============================================================================
    -- Query phase: get all the data we need for the update.
    -- =============================================================================

    -- Determine if we're at the latest data, so we can short-circuit in various places.
    _t := clock_timestamp();
    CREATE TEMPORARY TABLE is_latest AS (
        SELECT
            CASE WHEN COALESCE(max(report_ts_nominal), '01/01/1950'::timestamp) <= p_report_ts_nominal
                THEN 1 ELSE 0 END as is_latest
        FROM
            {{ params.pipeline_run_schema }}.pipeline_runs
        WHERE
            dag_name = '{{ params.dag_schema }}' AND
            version_table_name = '{{ params.version_table_name }}'
    );
    GET DIAGNOSTICS _rc = ROW_COUNT;
    step_name := 'define_is_latest'; duration_ms := EXTRACT(EPOCH FROM clock_timestamp() - _t) * 1000; row_count := _rc;
    RETURN NEXT;

    _t := clock_timestamp();
    INSERT INTO {{ params.pipeline_run_schema }}.pipeline_runs
    (
        report_ts_nominal,
        report_ts_actual,
        dag_name,
        version_table_name,
        dag_run_id,
        raw_file_name,
        is_patch,
        userid,
        comments
    )
    SELECT
        p_report_ts_nominal,
        p_report_ts_actual,
        '{{ params.dag_schema }}',
        '{{ params.version_table_name }}',
        p_dag_run_id,
        p_raw_file_name,
        CASE WHEN is_latest.is_latest = 0 THEN TRUE ELSE FALSE END,
        p_userid,
        p_version_history_comment
    FROM is_latest;
    GET DIAGNOSTICS _rc = ROW_COUNT;
    step_name := 'insert_pipeline_run'; duration_ms := EXTRACT(EPOCH FROM clock_timestamp() - _t) * 1000; row_count := _rc;
    RETURN NEXT;

    _t := clock_timestamp();
    CREATE TEMPORARY TABLE current_pipeline AS (
        SELECT
            pipeline_run_id as id,
            report_ts_actual as ts
        FROM
            {{ params.pipeline_run_schema }}.pipeline_runs
        WHERE
            dag_name = '{{ params.dag_schema }}' AND
            version_table_name = '{{ params.version_table_name }}' AND
            report_ts_actual = p_report_ts_actual
        ORDER BY pipeline_run_id DESC
        LIMIT 1
    );
    GET DIAGNOSTICS _rc = ROW_COUNT;
    step_name := 'define_current_pipeline'; duration_ms := EXTRACT(EPOCH FROM clock_timestamp() - _t) * 1000; row_count := _rc;
    RETURN NEXT;

    -- Next pipeline is used to bound the valid extent of the current patch value.
    -- We are only interested in pipeline runs that (a) affected the report
    -- timestamp nominal immediately after the current and (b) the most recent of
    -- all those pipeline runs.
    _t := clock_timestamp();
    CREATE TEMPORARY TABLE next_pipeline AS (
        SELECT
            pipeline_run_id as id,
            report_ts_nominal as ts
        FROM
            {{ params.pipeline_run_schema }}.pipeline_runs
        WHERE
            dag_name = '{{ params.dag_schema }}' AND
            version_table_name = '{{ params.version_table_name }}' AND
            report_ts_nominal > p_report_ts_nominal
        ORDER BY report_ts_nominal ASC, report_ts_actual DESC
        LIMIT 1
    );
    GET DIAGNOSTICS _rc = ROW_COUNT;
    step_name := 'define_next_pipeline'; duration_ms := EXTRACT(EPOCH FROM clock_timestamp() - _t) * 1000; row_count := _rc;
    RETURN NEXT;

    -- Get the previous version for each key.
    _t := clock_timestamp();
    CREATE TEMPORARY TABLE previous_version AS (
    (
        (
            -- PATCHING BRANCH
            -- This is just a performant way find the previous version per key (note the report_ts_nominal_start DESC in the
            -- ORDER BY).
            SELECT DISTINCT ON (
                {% for key in params.primary_keys -%}
                    main.{{ key }} {{ "" if loop.last else ", " }}
                {% endfor -%}
            )
            *
            FROM
                {{ params.dag_schema }}_versioned.{{ params.version_table_name }} AS main
            CROSS JOIN is_latest
            WHERE
                is_latest.is_latest = 0 AND
                main.report_ts_nominal_start <= p_report_ts_nominal
            ORDER BY
                {% for key in params.primary_keys -%}
                    main.{{ key }},
                {% endfor -%}
                main.report_ts_nominal_start DESC
        )
        -- LATEST DATA BRANCH
        UNION
        SELECT
            *
        FROM
            {{ params.dag_schema }}_versioned.{{ params.version_table_name }} AS main
        CROSS JOIN is_latest
        WHERE
            is_latest.is_latest = 1
            AND main.report_ts_nominal_end IS NULL
            AND main.report_ts_nominal_start <= p_report_ts_nominal
    ));
    GET DIAGNOSTICS _rc = ROW_COUNT;
    step_name := 'define_previous_version'; duration_ms := EXTRACT(EPOCH FROM clock_timestamp() - _t) * 1000; row_count := _rc;
    RETURN NEXT;

    -- Modify the raw table to have its own valid range, find the valid range of the
    -- previous version, and grab other useful variables.
    _t := clock_timestamp();
    CREATE TEMPORARY TABLE enriched_raw_table AS (
        SELECT
            {% for key in params.all_columns -%}
                r.{{ key }},
            {% endfor -%}
            p_report_ts_nominal as t2,
            next_pipeline.ts as t2p,
            pv.report_ts_nominal_start as t1,
            pv.report_ts_nominal_end as t3,
            {% for value_col in params.value_columns -%}
                pv.{{ value_col }} as previous_{{ value_col }},
            {% endfor -%}
            -- Logic phase: classify how to handle each row. This is the core
            -- interval splitting logic. The notation t1, t2, t2p, t3 comes from
            -- here:
            -- https://github.com/cmu-delphi/epidata-etl/wiki/Versioning-Usage-and-Internals
            CASE
                -- No overlap exists.
                -- [NULL, NULL) -> [t2, t2p)
                WHEN pv.report_ts_nominal_start IS NULL THEN 'new_key'

                -- Overlap exists, but no closing time (changing a latest value).
                WHEN pv.report_ts_nominal_start IS NOT NULL AND pv.report_ts_nominal_end IS NULL THEN
                    CASE
                        -- [t1, NULL) -> [t1, NULL)
                        WHEN pv.report_ts_nominal_start = p_report_ts_nominal AND next_pipeline.ts IS NULL THEN 'update_exact_match'
                        -- [t1, NULL) -> [t1, t2p), [t2p, NULL)
                        WHEN pv.report_ts_nominal_start = p_report_ts_nominal AND next_pipeline.ts IS NOT NULL THEN 'split_right'
                        -- [t1, NULL) -> [t1, t2), [t2, NULL)
                        WHEN pv.report_ts_nominal_start < p_report_ts_nominal AND next_pipeline.ts IS NULL THEN 'split_left'
                        -- [t1, NULL) -> [t1, t2), [t2, t2p), [t2p, NULL)
                        WHEN pv.report_ts_nominal_start < p_report_ts_nominal AND next_pipeline.ts IS NOT NULL THEN 'split_middle'
                    END

                -- Overlap exists and has a closing time (patching a value).
                WHEN pv.report_ts_nominal_start IS NOT NULL AND pv.report_ts_nominal_end IS NOT NULL THEN
                    CASE
                        -- [t1, t3) -> [t1, t3)
                        WHEN pv.report_ts_nominal_start = p_report_ts_nominal AND (next_pipeline.ts IS NULL OR pv.report_ts_nominal_end <= next_pipeline.ts) THEN 'update_exact_match'
                        -- [t1, t3) -> [t1, t2p), [t2p, t3)
                        WHEN pv.report_ts_nominal_start = p_report_ts_nominal AND next_pipeline.ts < pv.report_ts_nominal_end THEN 'split_right'
                        -- [t1, t3) -> [t1, t2), [t2, t3)
                        WHEN pv.report_ts_nominal_start < p_report_ts_nominal AND (next_pipeline.ts IS NULL OR pv.report_ts_nominal_end <= next_pipeline.ts) THEN 'split_left'
                        -- [t1, t3) -> [t1, t2), [t2, t2p), [t2p, t3)
                        WHEN pv.report_ts_nominal_start < p_report_ts_nominal AND next_pipeline.ts < pv.report_ts_nominal_end THEN 'split_middle'
                    END
            END as case_type,
            current_pipeline.id as pipeline_run_id,
            current_pipeline.ts as current_report_ts_actual,
            next_pipeline.ts as next_report_ts_actual
        FROM
            {{ params.dag_schema }}.{{ params.source_table_name }} as r
            LEFT JOIN current_pipeline ON TRUE
            LEFT JOIN next_pipeline ON TRUE
            LEFT JOIN previous_version pv ON
                {% for key in params.primary_keys -%}
                    pv.{{ key }} = r.{{ key }} AND
                {% endfor -%}
                TRUE
        WHERE
            -- AJJ Update. Note that time_value should not be hardcoded
            -- r.time_value >= '{{ params.report_ts_nominal }}'::date - INTERVAL '60 days' AND
            -- This is a simple comparison to see if the value has changed. It's
            -- useful for debugging, however, since many of these values are
            -- floating points, we want to be careful about precision issues, so
            -- long-term a tolerance comparison is better.
            -- {% for value_col in params.value_columns -%}
            --     pv.{{ value_col }} IS DISTINCT FROM r.{{ value_col }} OR
            -- {% endfor -%}
            -- FALSE
            -- This is the tolerance comparison.
            {% for value_col in params.value_columns -%}
            {% if params.column_types[value_col].upper() in ('DOUBLE PRECISION', 'FLOAT', 'REAL', 'NUMERIC') -%}
                ((pv.{{ value_col }} IS NULL AND r.{{ value_col }} IS NOT NULL) OR
                (r.{{ value_col }} IS NULL AND pv.{{ value_col }} IS NOT NULL) OR
                ABS(pv.{{ value_col }} - r.{{ value_col }}) > {{ params.value_tolerance }}) OR
            {% else -%}
                (pv.{{ value_col }} IS DISTINCT FROM r.{{ value_col }}) OR
            {% endif -%}
            {% endfor -%}
            FALSE
    );
    GET DIAGNOSTICS _rc = ROW_COUNT;
    step_name := 'define_enriched_raw_table'; duration_ms := EXTRACT(EPOCH FROM clock_timestamp() - _t) * 1000; row_count := _rc;
    RETURN NEXT;

    -- =============================================================================
    -- Mutate phase: update the versioned table.
    -- =============================================================================

    -- Update existing rows.
    _t := clock_timestamp();
    WITH rows_to_update AS (
        SELECT *
        FROM enriched_raw_table
        WHERE case_type != 'new_key'
    )
    UPDATE {{ params.dag_schema }}_versioned.{{ params.version_table_name }} AS main
    SET
        -- We choose to always shrink the existing range.
        report_ts_nominal_end = CASE
            WHEN r.case_type = 'update_exact_match' THEN r.t3
            WHEN r.case_type = 'split_right' THEN r.t2p
            WHEN r.case_type IN ('split_middle', 'split_left') THEN r.t2
            WHEN r.case_type = 'new_key' THEN NULL
        END,
        {% for value_col in params.value_columns -%}
            {{ value_col }} = CASE
                -- Update to new value only when t1 matches t2.
                WHEN r.case_type IN ('update_exact_match', 'split_right') THEN r.{{ value_col }}
                -- All other cases, use the previous value.
                ELSE r.previous_{{ value_col }}
            END,
        {% endfor -%}
        pipeline_run_id = r.pipeline_run_id,
        report_ts_actual = r.current_report_ts_actual,
        comments =
            {% if params.add_versioning_debug_comments -%}
            main.comments || ' Updated (' || r.case_type || '): ' || CAST(r.pipeline_run_id AS TEXT)
            {% else -%}
            main.comments
            {% endif -%}
    FROM rows_to_update AS r
    WHERE
        {% for key in params.primary_keys -%}
            main.{{ key }} = r.{{ key }} AND
        {% endfor -%}
        -- Note that it is crucial for the timestamps to have been rounded to
        -- appropriate resolution here. E.g. if the DAG is daily, these both
        -- should be the start of the day.
        main.report_ts_nominal_start = r.t1;
    GET DIAGNOSTICS _rc = ROW_COUNT;
    step_name := 'update_existing_rows'; duration_ms := EXTRACT(EPOCH FROM clock_timestamp() - _t) * 1000; row_count := _rc;
    RETURN NEXT;

    -- Insert new rows.
    _t := clock_timestamp();
    WITH rows_to_insert AS (
        -- These cases insert a row with the new value.
        -- new_key, split_left, split_middle (middle)
        SELECT
            t2 as report_ts_nominal_start,
            t2p as report_ts_nominal_end,
            {% for key in params.primary_keys -%}
                {{ key }},
            {% endfor -%}
            {% for value_col in params.value_columns -%}
                {{ value_col }},
            {% endfor -%}
            pipeline_run_id,
            FALSE as is_deleted,
            current_report_ts_actual as report_ts_actual,
            {% if params.add_versioning_debug_comments -%}
            'Inserted (' || case_type || '): ' || pipeline_run_id as comments
            {% else -%}
            '' as comments
            {% endif -%}
        FROM enriched_raw_table
        WHERE case_type IN ('new_key', 'split_left', 'split_middle')
        UNION ALL
        -- These cases insert a row with the previous value.
        -- split_right, split_middle (right)
        SELECT
            t2p as report_ts_nominal_start,
            t3 as report_ts_nominal_end,
            {% for key in params.primary_keys -%}
                {{ key }},
            {% endfor -%}
            {% for value_col in params.value_columns -%}
                previous_{{ value_col }},
            {% endfor -%}
            pipeline_run_id,
            FALSE as is_deleted,
            current_report_ts_actual as report_ts_actual,
            {% if params.add_versioning_debug_comments -%}
            'Inserted (' || case_type || '): ' || pipeline_run_id as comments
            {% else -%}
            '' as comments
            {% endif -%}
        FROM enriched_raw_table
        WHERE case_type IN ('split_right', 'split_middle')
    )
    INSERT INTO {{ params.dag_schema }}_versioned.{{ params.version_table_name }}
    (
        report_ts_nominal_start,
        report_ts_nominal_end,
        {% for key in params.all_columns -%}
            {{ key }},
        {% endfor -%}
        pipeline_run_id,
        is_deleted,
        report_ts_actual,
        comments
    )
    SELECT
        report_ts_nominal_start,
        report_ts_nominal_end,
        {% for key in params.all_columns -%}
            {{ key }},
        {% endfor -%}
        pipeline_run_id,
        is_deleted,
        report_ts_actual,
        comments
    FROM rows_to_insert;
    GET DIAGNOSTICS _rc = ROW_COUNT;
    step_name := 'insert_new_rows'; duration_ms := EXTRACT(EPOCH FROM clock_timestamp() - _t) * 1000; row_count := _rc;
    RETURN NEXT;

    -- TODO: (Dmitry) We need to go over deletions. I haven't looked at them much
    -- and we don't have any tests for them.

    -- Delete rows that were present in the previous version but are missing from
    -- the raw data.
    _t := clock_timestamp();
    WITH delete_me AS (
        SELECT
        {% for key in params.primary_keys -%}
            v.{{ key }},
        {% endfor -%}
        v.report_ts_nominal_start
        FROM {{ params.dag_schema }}_versioned.{{ params.version_table_name }} AS v
            -- TODO: This should probably be `previous_version` instead of scanning
            -- the massive history table again.
            -- Join to raw data and verify a difference.
            LEFT OUTER JOIN {{ params.dag_schema }}.{{ params.source_table_name }} AS r ON
            {% for key in params.primary_keys -%}
                r.{{ key }} = v.{{ key }} AND
            {% endfor -%}
            v.report_ts_nominal_start = p_report_ts_nominal
        CROSS JOIN current_pipeline
        CROSS JOIN is_latest
        WHERE
        -- row present in old version is missing from raw data
        {% for value_col in params.value_columns -%}
            r.{{ value_col }} IS NULL AND
        {% endfor -%}
        -- only delete things in the version that we're patching
        v.report_ts_nominal_start = p_report_ts_nominal AND
        -- only delete things which were last updated in a previous version. In other words, weren't present in this patch
        v.pipeline_run_id < current_pipeline.id AND
        -- only delete if we're not on latest data
        is_latest.is_latest = 0
    )
    UPDATE {{ params.dag_schema }}_versioned.{{ params.version_table_name }} AS main
    SET
        pipeline_run_id = current_pipeline.id,
        is_deleted = TRUE
    FROM
        delete_me CROSS JOIN current_pipeline
    WHERE
        {% for key in params.primary_keys -%}
            main.{{ key }} = delete_me.{{ key }} AND
        {% endfor -%}
        main.report_ts_nominal_start = delete_me.report_ts_nominal_start
    ;
    GET DIAGNOSTICS _rc = ROW_COUNT;
    step_name := 'delete_invalid_rows'; duration_ms := EXTRACT(EPOCH FROM clock_timestamp() - _t) * 1000; row_count := _rc;
    RETURN NEXT;

    DROP TABLE IF EXISTS is_latest, current_pipeline, next_pipeline, previous_version, enriched_raw_table;
END;
$fn$;
