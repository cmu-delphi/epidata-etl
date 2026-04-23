-- Update existing rows in the versioned table.
-- Reads from the `enriched_raw_table` temporary table created by ingest-enrich.sql.
--
-- Jinja parameters:
--   dag_schema, version_table_name, primary_keys, value_columns
--   add_versioning_debug_comments

WITH rows_to_update AS (
    SELECT *
    FROM enriched_raw_table
    WHERE case_type != 'new_key'
)
UPDATE {{ params.dag_schema }}_versioned.{{ params.version_table_name }} AS main
SET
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
    main.report_ts_nominal_start = r.t1;
