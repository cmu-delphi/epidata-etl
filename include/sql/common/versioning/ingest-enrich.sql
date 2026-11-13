-- Enrich source rows with their previous version, classify interval splits,
-- and filter out unchanged values (within tolerance).
-- Materializes into _enriched temp table for the subsequent UPDATE/INSERT steps.
--
-- Reads from the `previous_version` temporary table created by ingest-previous-version.sql.
--
-- Jinja parameters:
--   dag_schema, version_table_name, source_table_name
--   primary_keys, all_columns, value_columns, column_types, value_tolerance
--   report_ts_nominal  (t2: the current snapshot timestamp)
--   next_pipeline_ts   (t2p: bound of current patch; None → NULL)
--   current_pipeline_id
--   report_ts_actual   (the file's pull stamp, stored on each new or updated row)

-- The enrich join is the memory-hungry step; a bigger buffer keeps the hash
-- join from spilling. RESET at the bottom of the file.
SET work_mem = '512MB';

DROP TABLE IF EXISTS _enriched;
-- previous_version is a temp table (autovacuum never analyzes those), just built
-- by the previous step.
ANALYZE previous_version;

WITH
constants AS (
    SELECT
        '{{ params.report_ts_nominal }}'::timestamp AS t2,
        {% if params.next_pipeline_ts -%}
        '{{ params.next_pipeline_ts }}'::timestamp
        {%- else -%}
        NULL::timestamp
        {%- endif %} AS t2p,
        {{ params.current_pipeline_id }}::bigint AS pipeline_run_id,
        '{{ params.report_ts_actual }}'::timestamp AS report_ts_actual
),
enriched_raw_table AS (
    SELECT
        {% for key in params.all_columns -%}
            r.{{ key }},
        {% endfor -%}
        c.t2,
        c.t2p,
        pv.report_ts_nominal_start AS t1,
        pv.report_ts_nominal_end AS t3,
        {% for value_col in params.value_columns -%}
            pv.{{ value_col }} AS previous_{{ value_col }},
        {% endfor -%}
        {% for attr_col in params.attribute_columns | default([]) -%}
            pv.{{ attr_col }} AS previous_{{ attr_col }},
        {% endfor -%}
        pv.row_ctid,
        -- Core interval-splitting logic. Notation t1/t2/t2p/t3 from:
        -- https://github.com/cmu-delphi/epidata-etl/wiki/Versioning-Usage-and-Internals
        CASE
            -- No previous version: straight insert.
            -- [NULL, NULL) -> [t2, t2p)
            WHEN pv.report_ts_nominal_start IS NULL THEN 'new_key'

            -- Previous version is open (latest value).
            WHEN pv.report_ts_nominal_start IS NOT NULL AND pv.report_ts_nominal_end IS NULL THEN
                CASE
                    -- [t1, NULL) -> [t1, NULL)
                    WHEN pv.report_ts_nominal_start = c.t2 AND c.t2p IS NULL THEN 'update_exact_match'
                    -- [t1, NULL) -> [t1, t2p), [t2p, NULL)
                    WHEN pv.report_ts_nominal_start = c.t2 AND c.t2p IS NOT NULL THEN 'split_right'
                    -- [t1, NULL) -> [t1, t2), [t2, NULL)
                    WHEN pv.report_ts_nominal_start < c.t2 AND c.t2p IS NULL THEN 'split_left'
                    -- [t1, NULL) -> [t1, t2), [t2, t2p), [t2p, NULL)
                    WHEN pv.report_ts_nominal_start < c.t2 AND c.t2p IS NOT NULL THEN 'split_middle'
                END

            -- Previous version is closed (patching an older value).
            WHEN pv.report_ts_nominal_start IS NOT NULL AND pv.report_ts_nominal_end IS NOT NULL THEN
                CASE
                    -- [t1, t3) -> [t1, t3)
                    WHEN pv.report_ts_nominal_start = c.t2 AND (c.t2p IS NULL OR pv.report_ts_nominal_end <= c.t2p) THEN 'update_exact_match'
                    -- [t1, t3) -> [t1, t2p), [t2p, t3)
                    WHEN pv.report_ts_nominal_start = c.t2 AND c.t2p < pv.report_ts_nominal_end THEN 'split_right'
                    -- [t1, t3) -> [t1, t2), [t2, t3)
                    WHEN pv.report_ts_nominal_start < c.t2 AND (c.t2p IS NULL OR pv.report_ts_nominal_end <= c.t2p) THEN 'split_left'
                    -- [t1, t3) -> [t1, t2), [t2, t2p), [t2p, t3)
                    WHEN pv.report_ts_nominal_start < c.t2 AND c.t2p < pv.report_ts_nominal_end THEN 'split_middle'
                END
        END AS case_type,
        c.pipeline_run_id,
        c.report_ts_actual AS current_report_ts_actual
    FROM
        {{ params.dag_schema }}.{{ params.source_table_name }} AS r
        CROSS JOIN constants AS c
        LEFT JOIN previous_version pv ON
            {% for key in params.primary_keys -%}
                pv.{{ key }} = r.{{ key }} AND
            {% endfor -%}
            TRUE
    WHERE
        {% if params.time_window_days >= 0 -%}
        r.{{ params.time_window_column }} >= '{{ params.report_ts_nominal }}'::date - INTERVAL '{{ params.time_window_days }} days' AND
        {% endif -%}
        -- Ensure that keys that have never been seen before are always ingested, regardless of value.
        (pv.report_ts_nominal_start IS NULL OR
        {% for value_col in params.value_columns -%}
        {% if params.column_types[value_col].upper() in ('DOUBLE PRECISION', 'FLOAT', 'FLOAT4', 'FLOAT8', 'REAL', 'NUMERIC') -%}
            -- NULL and NaN both mean "no value"; treat them as equivalent.
            -- Also, avoid running into abs(NaN - NaN) > tolerance, which is always TRUE.
            (((pv.{{ value_col }} IS NULL OR pv.{{ value_col }} = 'NaN'::double precision)
              != (r.{{ value_col }} IS NULL OR r.{{ value_col }} = 'NaN'::double precision))
             OR (pv.{{ value_col }} IS NOT NULL AND r.{{ value_col }} IS NOT NULL
                 AND pv.{{ value_col }} != 'NaN'::double precision AND r.{{ value_col }} != 'NaN'::double precision
                 AND ABS(pv.{{ value_col }} - r.{{ value_col }}) > {{ params.value_tolerance }})) OR
        {% else -%}
            (pv.{{ value_col }} IS DISTINCT FROM r.{{ value_col }}) OR
        {% endif -%}
        {% endfor -%}
        FALSE)
)
SELECT * INTO TEMPORARY TABLE _enriched FROM enriched_raw_table;

RESET work_mem;