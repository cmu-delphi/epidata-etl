-- Insert new rows into the versioned table.
-- Reads from the `enriched_raw_table` temporary table created by ingest-enrich.sql.
--
-- Jinja parameters:
--   dag_schema, version_table_name, all_columns, primary_keys, value_columns
--   add_versioning_debug_comments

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
FROM (
    -- These cases insert a row with the new value.
    -- new_key, split_left, split_middle (middle)
    SELECT
        t2 AS report_ts_nominal_start,
        t2p AS report_ts_nominal_end,
        {% for key in params.primary_keys -%}
            {{ key }},
        {% endfor -%}
        {% for value_col in params.value_columns -%}
            {{ value_col }},
        {% endfor -%}
        pipeline_run_id,
        FALSE AS is_deleted,
        current_report_ts_actual AS report_ts_actual,
        {% if params.add_versioning_debug_comments -%}
        'Inserted (' || case_type || '): ' || pipeline_run_id AS comments
        {% else -%}
        '' AS comments
        {% endif -%}
    FROM enriched_raw_table
    WHERE case_type IN ('new_key', 'split_left', 'split_middle')

    UNION ALL

    -- These cases insert a row with the previous value.
    -- split_right, split_middle (right)
    SELECT
        t2p AS report_ts_nominal_start,
        t3 AS report_ts_nominal_end,
        {% for key in params.primary_keys -%}
            {{ key }},
        {% endfor -%}
        {% for value_col in params.value_columns -%}
            previous_{{ value_col }},
        {% endfor -%}
        pipeline_run_id,
        FALSE AS is_deleted,
        current_report_ts_actual AS report_ts_actual,
        {% if params.add_versioning_debug_comments -%}
        'Inserted (' || case_type || '): ' || pipeline_run_id AS comments
        {% else -%}
        '' AS comments
        {% endif -%}
    FROM enriched_raw_table
    WHERE case_type IN ('split_right', 'split_middle')
) rows_to_insert;
