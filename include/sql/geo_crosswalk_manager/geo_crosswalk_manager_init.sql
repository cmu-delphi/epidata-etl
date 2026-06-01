-- During testing you will want this, if you change schema of the tables below.
{% if params.clear_existing_tables %}
DROP SCHEMA IF EXISTS {{ params.schema_name }} CASCADE;
{% endif %}
-- Schema
CREATE SCHEMA IF NOT EXISTS {{ params.schema_name }};
-- Registry of crosswalk versions. Each row points at a separate per-version
-- table whose schema is determined at load time from the source parquet file.
-- Downstream DAGs pin a version_id and look up the table name from here.
CREATE TABLE IF NOT EXISTS {{ params.schema_name }}.crosswalk_versions (
    version_id integer PRIMARY KEY, -- e.g. 20230102
    table_name VARCHAR(255) NOT NULL UNIQUE, -- e.g. "crosswalk_20230102"
    -- {column_name: pg_type} captured at load time from the parquet header.
    -- Lets downstream tooling introspect the schema of a given version
    -- without round-tripping through information_schema.
    schema JSONB NOT NULL,
    source_file VARCHAR(255),
    source_file_etag VARCHAR(255),
    created_timestamp TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
