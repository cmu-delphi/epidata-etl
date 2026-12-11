-- UPDATE existing rows in the versioned table.
-- Reads from the `_enriched` temporary table created by ingest-enrich.sql.
--
-- Uses ctid from previous_version for direct physical row updates, avoiding
-- full table scans of the versioned table.
--
-- Jinja parameters:
--   dag_schema, version_table_name, all_columns, value_columns
--   add_versioning_debug_comments

UPDATE {{ params.dag_schema }}_versioned.{{ params.version_table_name }} AS target
SET
    report_ts_nominal_end = CASE
        WHEN e.case_type = 'update_exact_match' THEN e.t3
        WHEN e.case_type = 'split_right' THEN e.t2p
        WHEN e.case_type IN ('split_middle', 'split_left') THEN e.t2
    END,
    {% for value_col in params.value_columns -%}
    {{ value_col }} = CASE
        WHEN e.case_type IN ('update_exact_match', 'split_right') THEN e.{{ value_col }}
        ELSE e.previous_{{ value_col }}
    END,
    {% endfor -%}
    {% for attr_col in params.attribute_columns | default([]) -%}
    {{ attr_col }} = CASE
        WHEN e.case_type IN ('update_exact_match', 'split_right') THEN e.{{ attr_col }}
        ELSE e.previous_{{ attr_col }}
    END,
    {% endfor -%}
    pipeline_run_id = e.pipeline_run_id,
    report_ts_actual = e.current_report_ts_actual,
    comments =
        {% if params.add_versioning_debug_comments -%}
        target.comments || ' Updated (' || e.case_type || '): ' || CAST(e.pipeline_run_id AS TEXT)
        {% else -%}
        target.comments
        {% endif -%}
FROM _enriched AS e
WHERE target.ctid = e.row_ctid
    AND e.case_type != 'new_key';
