-- Record the commit time of a write to one table group of a versioned table.
-- Run it after the write, in the same transaction.
--
-- Jinja parameters:
--   dag_schema, version_table_name
--   update_time_column: archive_update_time, latest_update_time, or metadata_update_time
--   pipeline_run_schema (optional, default versioning)

INSERT INTO {{ params.pipeline_run_schema | default('versioning') }}.update_times
    (dag_name, version_table_name, {{ params.update_time_column }})
VALUES ('{{ params.dag_schema }}', '{{ params.version_table_name }}', clock_timestamp())
ON CONFLICT (dag_name, version_table_name) DO UPDATE SET
    {{ params.update_time_column }} = EXCLUDED.{{ params.update_time_column }};
