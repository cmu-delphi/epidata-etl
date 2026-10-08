-- =============================================================================
-- 0010: convert the metadata_<table>_* materialized views to plain tables
--
-- metadata.sql now upserts the ingest delta into plain tables instead of
-- refreshing materialized views. A plain REFRESH took an ACCESS EXCLUSIVE lock
-- until the ingest transaction committed, which blocked all readers.
--
-- Each view is copied into a table of the same name, with the unique index
-- that metadata.sql uses as its ON CONFLICT target. The copy keeps the data,
-- so no full scan of the versioned table is necessary. A view that was never
-- populated is dropped; run the refresh_metadata_tables utility DAG for it.
--
-- Run at merge time, before the new metadata.sql runs: metadata.sql cannot
-- insert into a materialized view. Safe to re-run (name-pattern discovery
-- only finds views that are not converted yet).
-- After it runs, run grant_schema_permissions for each converted schema.
-- =============================================================================

DO $$
DECLARE
    r RECORD;
    key_columns TEXT;
BEGIN
    FOR r IN
        SELECT schemaname, matviewname, ispopulated
        FROM pg_matviews
        WHERE schemaname LIKE '%\_versioned'
          AND matviewname ~ '^metadata_.+_(time_value|all_versions|other_keys|coverage_crossref)$'
    LOOP
        IF NOT r.ispopulated THEN
            EXECUTE format('DROP MATERIALIZED VIEW %I.%I', r.schemaname, r.matviewname);
            RAISE NOTICE 'Dropped unpopulated matview %.%; rebuild it with refresh_metadata_tables',
                r.schemaname, r.matviewname;
            CONTINUE;
        END IF;

        EXECUTE format('CREATE TABLE %I.%I AS TABLE %I.%I',
            r.schemaname, r.matviewname || '_converting', r.schemaname, r.matviewname);
        EXECUTE format('DROP MATERIALIZED VIEW %I.%I', r.schemaname, r.matviewname);
        EXECUTE format('ALTER TABLE %I.%I RENAME TO %I',
            r.schemaname, r.matviewname || '_converting', r.matviewname);

        -- The coverage_crossref key is its group-by columns. For the other
        -- tables, all columns are the key.
        SELECT string_agg(quote_ident(column_name), ', ' ORDER BY ordinal_position)
        INTO key_columns
        FROM information_schema.columns
        WHERE table_schema = r.schemaname
          AND table_name = r.matviewname
          AND column_name NOT IN ('source', 'min_time_value', 'max_time_value');

        EXECUTE format('CREATE UNIQUE INDEX %I ON %I.%I (%s) NULLS NOT DISTINCT',
            r.matviewname || '_key', r.schemaname, r.matviewname, key_columns);
        RAISE NOTICE 'Converted %.% to a table', r.schemaname, r.matviewname;
    END LOOP;
END $$;
