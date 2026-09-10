-- =============================================================================
-- 0008: drop the <table>_latest materialized views
--
-- Versioning no longer creates or refreshes a per-table "latest" matview; the
-- open snapshot is read directly from the versioned table
-- (report_ts_nominal_end IS NULL). Names are templated per
-- (dag_schema, version_table_name), so discover them dynamically.
--
-- Run at merge time. Safe to re-run (IF EXISTS + name-pattern discovery).
-- =============================================================================

DO $$
DECLARE
    r RECORD;
BEGIN
    FOR r IN
        SELECT schemaname, matviewname
        FROM pg_matviews
        WHERE schemaname LIKE '%\_versioned'
          AND matviewname LIKE '%\_latest'
    LOOP
        EXECUTE format('DROP MATERIALIZED VIEW IF EXISTS %I.%I', r.schemaname, r.matviewname);
        RAISE NOTICE 'Dropped matview %.%', r.schemaname, r.matviewname;
    END LOOP;
END $$;
