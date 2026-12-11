-- INSERT new rows into the versioned table.
-- Reads from the `_enriched` temporary table created by ingest-enrich.sql.
--
-- Combines new-value rows (new_key, split_left, split_middle) and
-- restored-value rows (split_right, split_middle) into a single INSERT
-- via UNION ALL.
--
-- The keys and version start of every inserted row are kept in the `_inserted`
-- temp table, which metadata.sql reads. It is one statement so it can be
-- prefixed with EXPLAIN.
--
-- Jinja parameters:
--   dag_schema, version_table_name, all_columns, primary_keys, value_columns,
--   attribute_columns (optional)
--   add_versioning_debug_comments

CREATE TEMPORARY TABLE _inserted ON COMMIT DROP AS
WITH ins AS (
INSERT INTO {{ params.dag_schema }}_versioned.{{ params.version_table_name }} (
    report_ts_nominal_start,
    report_ts_nominal_end,
    {% for key in params.primary_keys -%}
        {{ key }},
    {% endfor -%}
    {% for value_col in params.value_columns -%}
        {{ value_col }},
    {% endfor -%}
    {% for attr_col in params.attribute_columns | default([]) -%}
        {{ attr_col }},
    {% endfor -%}
    pipeline_run_id,
    is_deleted,
    report_ts_actual,
    comments
)
-- New-value rows (new_key, split_left, split_middle).
SELECT
    e.t2,
    e.t2p,
    {% for key in params.primary_keys -%}
        e.{{ key }},
    {% endfor -%}
    {% for value_col in params.value_columns -%}
        e.{{ value_col }},
    {% endfor -%}
    {% for attr_col in params.attribute_columns | default([]) -%}
        e.{{ attr_col }},
    {% endfor -%}
    e.pipeline_run_id,
    FALSE,
    e.current_report_ts_actual,
    {% if params.add_versioning_debug_comments -%}
    'Inserted (' || e.case_type || '): ' || CAST(e.pipeline_run_id AS TEXT)
    {% else -%}
    ''
    {% endif -%}
FROM _enriched AS e
WHERE e.case_type IN ('new_key', 'split_left', 'split_middle')

UNION ALL

-- Restored-value rows (split_right, split_middle).
-- These carry the *previous* values forward into the tail interval.
SELECT
    e.t2p,
    e.t3,
    {% for key in params.primary_keys -%}
        e.{{ key }},
    {% endfor -%}
    {% for value_col in params.value_columns -%}
        e.previous_{{ value_col }},
    {% endfor -%}
    {% for attr_col in params.attribute_columns | default([]) -%}
        e.previous_{{ attr_col }},
    {% endfor -%}
    e.pipeline_run_id,
    FALSE,
    e.current_report_ts_actual,
    {% if params.add_versioning_debug_comments -%}
    'Inserted (' || e.case_type || '): ' || CAST(e.pipeline_run_id AS TEXT)
    {% else -%}
    ''
    {% endif -%}
FROM _enriched AS e
WHERE e.case_type IN ('split_right', 'split_middle')
RETURNING
    report_ts_nominal_start,
    {% for key in params.primary_keys -%}
        {{ key }}{{ "" if loop.last else "," }}
    {% endfor %}
)
SELECT * FROM ins;
