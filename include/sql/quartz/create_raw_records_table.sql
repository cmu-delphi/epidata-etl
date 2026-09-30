-- Idempotent setup for the persistent raw-record table -- see
-- constants.py::RAW_RECORDS_TABLE and INDICATOR_ANALYSIS_SUMMARY.md's "Bug B".
-- Deliberately NOT create_and_overwrite_tables.sql: that template's
-- `overwrite=False` path is a plain `CREATE TABLE` with no `IF NOT EXISTS`,
-- which would fail every run after the first. This table is permanent and
-- shared across every run for both assays -- never dropped, never
-- recreated, just appended to (see accumulate_raw_records.sql).
CREATE TABLE IF NOT EXISTS {{ params.source }}.{{ params.table_name }} (
    result_id TEXT PRIMARY KEY,
    {% for key, value in params.columns.items() -%}
        {% if key != "result_id" -%}
    {{ key }} {{ value }},
        {% endif -%}
    {% endfor -%}
    inserted_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS {{ params.table_name }}_assay_time_value
    ON {{ params.source }}.{{ params.table_name }} (assay, time_value);
