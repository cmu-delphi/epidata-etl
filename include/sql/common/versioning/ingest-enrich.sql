-- Enrich source rows with their previous version, classify interval splits,
-- and filter out unchanged values (within tolerance).
-- Materializes into enriched_raw_table temp table for the subsequent UPDATE/INSERT steps.
--
-- Reads from the `previous_version` temporary table created by ingest-previous-version.sql.
--
-- Jinja parameters:
--   dag_schema, version_table_name, source_table_name
--   primary_keys, all_columns, value_columns, column_types, value_tolerance
--   report_ts_nominal  (t2: the current snapshot timestamp)
--   next_pipeline_ts   (t2p: bound of current patch; None → NULL)
--   current_pipeline_id, current_pipeline_ts

CREATE TEMPORARY TABLE enriched_raw_table ON COMMIT DROP AS (
    WITH raw_joined AS (
        SELECT
            {% for key in params.all_columns -%}
                r.{{ key }},
            {% endfor -%}
            '{{ params.report_ts_nominal }}'::timestamp AS t2,
            {% if params.next_pipeline_ts -%}
            '{{ params.next_pipeline_ts }}'::timestamp
            {%- else -%}
            NULL::timestamp
            {%- endif %} AS t2p,
            pv.report_ts_nominal_start AS t1,
            pv.report_ts_nominal_end AS t3,
            {% for value_col in params.value_columns -%}
                pv.{{ value_col }} AS previous_{{ value_col }},
            {% endfor -%}
            {{ params.current_pipeline_id }}::bigint AS pipeline_run_id,
            '{{ params.current_pipeline_ts }}'::timestamp AS current_report_ts_actual,
            {% if params.next_pipeline_ts -%}
            '{{ params.next_pipeline_ts }}'::timestamp
            {%- else -%}
            NULL::timestamp
            {%- endif %} AS next_report_ts_actual
        FROM
            {{ params.dag_schema }}.{{ params.source_table_name }} AS r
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
            -- Only include rows where a value has changed (within tolerance).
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
    )
    SELECT
        *,
        -- Classify how to handle each row. The notation t1, t2, t2p, t3 comes from
        -- https://github.com/cmu-delphi/epidata-etl/wiki/Versioning-Usage-and-Internals
        CASE
            -- No overlap exists.
            -- [NULL, NULL) -> [t2, t2p)
            WHEN t1 IS NULL THEN 'new_key'

            -- Overlap exists, no closing time (changing a latest value).
            WHEN t1 IS NOT NULL AND t3 IS NULL THEN
                CASE
                    -- [t1, NULL) -> [t1, NULL)
                    WHEN t1 = t2 AND t2p IS NULL THEN 'update_exact_match'
                    -- [t1, NULL) -> [t1, t2p), [t2p, NULL)
                    WHEN t1 = t2 AND t2p IS NOT NULL THEN 'split_right'
                    -- [t1, NULL) -> [t1, t2), [t2, NULL)
                    WHEN t1 < t2 AND t2p IS NULL THEN 'split_left'
                    -- [t1, NULL) -> [t1, t2), [t2, t2p), [t2p, NULL)
                    WHEN t1 < t2 AND t2p IS NOT NULL THEN 'split_middle'
                END

            -- Overlap exists with a closing time (patching a value).
            WHEN t1 IS NOT NULL AND t3 IS NOT NULL THEN
                CASE
                    -- [t1, t3) -> [t1, t3)
                    WHEN t1 = t2 AND (t2p IS NULL OR t3 <= t2p) THEN 'update_exact_match'
                    -- [t1, t3) -> [t1, t2p), [t2p, t3)
                    WHEN t1 = t2 AND t2p < t3 THEN 'split_right'
                    -- [t1, t3) -> [t1, t2), [t2, t3)
                    WHEN t1 < t2 AND (t2p IS NULL OR t3 <= t2p) THEN 'split_left'
                    -- [t1, t3) -> [t1, t2), [t2, t2p), [t2p, t3)
                    WHEN t1 < t2 AND t2p < t3 THEN 'split_middle'
                END
        END AS case_type
    FROM raw_joined
);
