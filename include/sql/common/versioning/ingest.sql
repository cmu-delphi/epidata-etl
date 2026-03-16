-- This script handles inserting data into our main versioning table (audit
-- table is updated via triggers). See here for a high-level overview:
-- https://github.com/cmu-delphi/epidata-etl/wiki/Versioning-Usage-and-Internals

-- Parameters:
-- * pipeline_run_schema : the schema of the pipeline run metadata table
-- * dag_schema : the schema of the DAG
-- * source_table_name : the name of the source table
-- * value_columns : the value columns in the table; note that for patching
--                   purposes, if any of the values are different, we consider
--                   the entire row to be different
-- * value_tolerance : the tolerance for comparing previous values for the value column
-- * primary_keys : a list of the key columns (non-value columns, e.g. geo_value, time_value)
-- * all_columns : a union of all columns in the table
-- * report_ts_nominal : the timestamp of the source data
-- * report_ts_actual : the timestamp of the pipeline run
-- * raw_file_name : the name of the raw file
-- * userid : the user who ran the pipeline
-- * version_history_comment : the comments for the pipeline run
-- * add_versioning_debug_comments : determines whether to include comments

-- Expectations:
-- * Source table already exists at dag_schema.source_table_name
-- * Make sure the report_ts_nominal has been rounded to the DAG-appropriate
--   resolution, i.e. for daily DAGs, round it to the start of the day, for hourly
--   DAGs, round it to the start of the hour, for weekly DAGs, round it to the
--   start of the week, etc. You don't need to round report_ts_actual.

BEGIN;

-- =============================================================================
-- Query phase: get all the data we need for the update.
-- =============================================================================

-- Determine if we're at the latest data, so we can short-circuit in various places.
CREATE TEMPORARY TABLE is_latest as (
    SELECT
        CASE WHEN COALESCE(max(report_ts_nominal), '01/01/1950'::timestamp) <= '{{ params.report_ts_nominal }}'::timestamp
            THEN 1 ELSE 0 END as is_latest
    FROM
        {{ params.pipeline_run_schema }}.pipeline_runs
    WHERE
        dag_name = '{{ params.dag_schema }}'
);

INSERT INTO {{ params.pipeline_run_schema }}.pipeline_runs
(
    report_ts_nominal,
    report_ts_actual,
    dag_name,
    raw_file_name,
    is_patch,
    userid,
    comments
)
SELECT
    '{{ params.report_ts_nominal }}',
    '{{ params.report_ts_actual }}',
    '{{ params.dag_schema }}',
    '{{ params.raw_file_name }}',
    CASE WHEN is_latest.is_latest = 0 THEN TRUE ELSE FALSE END,
    '{{ params.userid }}',
    '{{ params.version_history_comment }}'
FROM is_latest;

CREATE TEMPORARY TABLE current_pipeline as (
    SELECT
        pipeline_run_id as id,
        report_ts_actual as ts
    FROM
        {{ params.pipeline_run_schema }}.pipeline_runs
    WHERE
        dag_name = '{{ params.dag_schema }}' AND
        report_ts_actual = '{{ params.report_ts_actual }}'
    ORDER BY pipeline_run_id DESC
    LIMIT 1
);

-- Next pipeline is used to bound the valid extent of the current patch value.
-- We are only interested in pipeline runs that (a) affected the report
-- timestamp nominal immediately after the current and (b) the most recent of
-- all those pipeline runs.
CREATE TEMPORARY TABLE next_pipeline as (
    SELECT
        pipeline_run_id as id,
        report_ts_nominal as ts
    FROM
        {{ params.pipeline_run_schema }}.pipeline_runs
    WHERE
        dag_name = '{{ params.dag_schema }}' AND
        report_ts_nominal > '{{ params.report_ts_nominal }}'
    ORDER BY report_ts_nominal ASC, report_ts_actual DESC
    LIMIT 1
);

-- Get the previous version for each key.
CREATE TEMP TABLE enriched_raw_table AS 
WITH previous_version AS (

    
    -- PATCHING BRANCH
    -- This is just a performant way find the previous version per key (note the report_ts_nominal_start DESC in the
    -- ORDER BY).
    (
        SELECT DISTINCT ON (
            {% for key in params.primary_keys -%}
                main.{{ key }} {{ "" if loop.last else ", " }}
            {% endfor -%}
        )
        *
        FROM
            {{ params.dag_schema }}_versioned.{{ params.sub_source }} AS main
        CROSS JOIN is_latest
        WHERE
            is_latest.is_latest = 0 AND
            main.report_ts_nominal_start <= '{{ params.report_ts_nominal }}'
            -- AJJ update; note that time_value should not be hardcoded
            -- AND main.time_value >= '{{ params.report_ts_nominal }}'::date - INTERVAL '60 days'
        -- TODO: Do we still need this?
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
        {{ params.dag_schema }}_versioned.{{ params.sub_source }} AS main
    CROSS JOIN is_latest
    WHERE
        is_latest.is_latest = 1
        AND main.report_ts_nominal_end IS NULL
        AND main.report_ts_nominal_start <= '{{ params.report_ts_nominal }}'
        -- AJJ update; time_value should not be hardcoded
        -- AND main.time_value >= '{{ params.report_ts_nominal }}'::date - INTERVAL '60 days'
)

-- Modify the raw table to have its own valid range, find the valid range of the
-- previous version, and grab other useful variables.

SELECT
    {% for key in params.all_columns -%}
        r.{{ key }},
    {% endfor -%}
    '{{ params.report_ts_nominal }}'::timestamp as t2,
    next_pipeline.ts as t2p,
    pv.report_ts_nominal_start as t1,
    pv.report_ts_nominal_end as t3,
    {% for value_col in params.value_columns -%}
        pv.{{ value_col }} as previous_{{ value_col }},
    {% endfor -%}
    CASE
        -- No overlap exists.
        -- [NULL, NULL) -> [t2, t2p)
        WHEN pv.report_ts_nominal_start IS NULL THEN 'new_key'

        -- Overlap exists, but no closing time (changing a latest value).
        WHEN pv.report_ts_nominal_start IS NOT NULL AND  pv.report_ts_nominal_end IS NULL THEN
            CASE
                -- [t1, NULL) -> [t1, NULL)
                WHEN pv.report_ts_nominal_start = next_pipeline.ts AND next_pipeline.ts IS NULL THEN 'update_exact_match'
                -- [t1, NULL) -> [t1, t2p), [t2p, NULL)
                WHEN pv.report_ts_nominal_start = next_pipeline.ts AND next_pipeline.ts IS NOT NULL THEN 'split_right'
                -- [t1, NULL) -> [t1, t2), [t2, NULL)
                WHEN pv.report_ts_nominal_start < next_pipeline.ts AND next_pipeline.ts IS NULL THEN 'split_left'
                -- [t1, NULL) -> [t1, t2), [t2, t2p), [t2p, NULL)
                WHEN pv.report_ts_nominal_start < next_pipeline.ts AND next_pipeline.ts IS NOT NULL THEN 'split_middle'
            END

        -- Overlap exists and has a closing time (patching a value).
        WHEN pv.report_ts_nominal_start IS NOT NULL AND pv.report_ts_nominal_end IS NOT NULL THEN
            CASE
                -- [t1, t3) -> [t1, t3)
                WHEN pv.report_ts_nominal_start = next_pipeline.ts AND (next_pipeline.ts IS NULL OR  pv.report_ts_nominal_end <= next_pipeline.ts) THEN 'update_exact_match'
                -- [t1, t3) -> [t1, t2p), [t2p, t3)
                WHEN pv.report_ts_nominal_start = next_pipeline.ts AND next_pipeline.ts <  pv.report_ts_nominal_end THEN 'split_right'
                -- [t1, t3) -> [t1, t2), [t2, t3)
                WHEN pv.report_ts_nominal_start < next_pipeline.ts AND (next_pipeline.ts IS NULL OR  pv.report_ts_nominal_end <= next_pipeline.ts) THEN 'split_left'
                -- [t1, t3) -> [t1, t2), [t2, t2p), [t2p, t3)
                WHEN pv.report_ts_nominal_start < next_pipeline.ts AND next_pipeline.ts <  pv.report_ts_nominal_end THEN 'split_middle'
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
        ((pv.{{ value_col }} IS NULL AND r.{{ value_col }} IS NOT NULL) OR
        (r.{{ value_col }} IS NULL AND pv.{{ value_col }} IS NOT NULL) OR
        ABS(pv.{{ value_col }} - r.{{ value_col}}) > {{ params.value_tolerance }}) OR
    {% endfor -%}
    FALSE
;

    -- ORDER BY
    --     {% for key in params.primary_keys -%}
    --         r.{{ key }} {{ "" if loop.last else ", " }}
    --     {% endfor -%}


-- =============================================================================
-- Logic phase: classify how to handle each row.
-- =============================================================================


-- DEBUG: Export case_type assignments to CSV.
-- Use `docker exec airflow-demo_7434b2-postgres-1 ls /tmp` to find the files
-- and `docker exec airflow-demo_7434b2-postgres-1 cat /tmp/` to view.
-- COPY (SELECT * FROM enriched_raw_table) TO '/tmp/case_types_{{ params.report_ts_nominal }}_{{ params.report_ts_actual }}.csv' CSV HEADER;
-- COPY (SELECT * FROM previous_version) TO '/tmp/previous_version_{{ params.report_ts_nominal }}_{{ params.report_ts_actual }}.csv' CSV HEADER;


-- =============================================================================
-- Mutate phase: update the versioned table.
-- =============================================================================

-- Update existing rows.
WITH rows_to_update AS (
    SELECT *
    FROM enriched_raw_table
    WHERE case_type != 'new_key'
)
UPDATE {{ params.dag_schema }}_versioned.{{ params.sub_source }} AS main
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
    -- Note that it is crucial that it is crucial for the timestamps to have
    -- been rounded to appropriate resolution here. E.g. if the DAG is daily,
    -- these both should be the start of the day.
    main.report_ts_nominal_start = r.t1;

-- Insert new rows.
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
INSERT INTO {{ params.dag_schema }}_versioned.{{ params.sub_source }}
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

-- TODO: (Dmitry) We need to go over deletions. I haven't looked at them much
-- and we don't have any tests for them.

-- Delete rows that were present in the previous version but are missing from
-- the raw data.
WITH delete_me AS (
    SELECT
    {% for key in params.primary_keys -%}
        v.{{ key }},
    {% endfor -%}
    v.report_ts_nominal_start
    FROM {{ params.dag_schema }}_versioned.{{ params.sub_source }} AS v
        -- TODO: This should probably be `previous_version` instead of scanning
        -- the massive history table again.
        -- Join to raw data and verify a difference.
        LEFT OUTER JOIN {{ params.dag_schema }}.{{ params.source_table_name }} AS r ON
        {% for key in params.primary_keys -%}
            r.{{ key }} = v.{{ key }} AND
        {% endfor -%}
        v.report_ts_nominal_start = '{{ params.report_ts_nominal }}'
    CROSS JOIN current_pipeline
    CROSS JOIN is_latest
    WHERE
    -- row present in old version is missing from raw data
    {% for value_col in params.value_columns -%}
        r.{{ value_col }} IS NULL AND
    {% endfor -%}
    -- only delete things in the version that we're patching
    v.report_ts_nominal_start = '{{ params.report_ts_nominal }}' AND
    -- only delete things which were last updated in a previous version. In other words, weren't present in this patch
    v.pipeline_run_id < current_pipeline.id AND
    -- only delete if we're not on latest data
    is_latest.is_latest = 0
)
UPDATE {{ params.dag_schema }}_versioned.{{ params.sub_source }} AS main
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


END;
