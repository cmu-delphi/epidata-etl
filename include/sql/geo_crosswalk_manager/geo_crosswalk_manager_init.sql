-- Loaded crosswalk versions are left in place: running DAGs read them, and the
-- load step swaps a changed version in atomically. The schema itself is created
-- centrally (see create_schemas.sql). Here we only drop staging tables
-- (crosswalk_raw_*, plus their aggregates) left behind by a failed run, and
-- create the registry if it is missing.
DO $$
DECLARE
    tbl text;
BEGIN
    FOR tbl IN
        SELECT tablename
        FROM pg_tables
        WHERE schemaname = '{{ params.schema_name }}'
          AND tablename LIKE 'crosswalk\_raw\_%'
    LOOP
        EXECUTE format('DROP TABLE IF EXISTS %I.%I CASCADE', '{{ params.schema_name }}', tbl);
    END LOOP;
END
$$;
-- Registry of crosswalk versions. Each row points at a separate per-version
-- table whose schema is determined at load time from the source parquet file.
-- Downstream DAGs pin a version_id and look up the table name from here.
CREATE TABLE IF NOT EXISTS {{ params.schema_name }}.crosswalk_versions (
    version_id text PRIMARY KEY, -- e.g. "20230102" or "vha" (VHA enrollment)
    table_name TEXT NOT NULL UNIQUE, -- e.g. "crosswalk_20230102"
    -- {column_name: pg_type} captured at load time from the parquet header.
    -- Lets downstream tooling introspect the schema of a given version
    -- without round-tripping through information_schema.
    schema JSONB NOT NULL,
    source_file TEXT,
    source_file_etag TEXT,
    created_timestamp TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
