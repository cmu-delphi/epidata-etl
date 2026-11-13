-- The manager rebuilds every crosswalk from scratch on each run. The schema
-- itself is created centrally (see create_schemas.sql), so here we drop only the
-- crosswalk objects we own — the registry plus every per-version/staging table
-- (named crosswalk_*) — rather than dropping the whole schema out from under
-- anything else that might share it.
DO $$
DECLARE
    tbl text;
BEGIN
    FOR tbl IN
        SELECT tablename
        FROM pg_tables
        WHERE schemaname = '{{ params.schema_name }}'
          AND tablename LIKE 'crosswalk\_%'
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
