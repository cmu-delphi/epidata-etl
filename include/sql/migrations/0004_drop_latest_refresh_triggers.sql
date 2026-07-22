-- =============================================================================
-- 0004: drop the per-statement _latest refresh triggers
--
-- The after_anything_<dag>_<table> triggers refreshed <table>_latest on every
-- INSERT / UPDATE / DELETE statement (AFTER ... FOR EACH STATEMENT), inside the
-- ingest transaction. That meant 2-3 full rebuilds of the entire open snapshot
-- per run, on the write critical path -- the dominant cost in slow ingests.
--
-- Trigger/function names are templated per (dag_schema, version_table_name), so
-- we discover them dynamically rather than hardcoding each table.
--
-- Run at merge time. Safe to re-run (IF EXISTS + name-pattern discovery).
-- =============================================================================

DO $$
DECLARE
    r RECORD;
BEGIN
    -- Drop the triggers.
    FOR r IN
        SELECT n.nspname AS schema_name, c.relname AS table_name, t.tgname AS trigger_name
        FROM pg_trigger t
        JOIN pg_class c ON c.oid = t.tgrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE t.tgname LIKE 'after_anything_%'
          AND NOT t.tgisinternal
    LOOP
        EXECUTE format('DROP TRIGGER IF EXISTS %I ON %I.%I',
                       r.trigger_name, r.schema_name, r.table_name);
        RAISE NOTICE 'Dropped trigger % on %.%', r.trigger_name, r.schema_name, r.table_name;
    END LOOP;

    -- Drop the trigger functions (created unqualified, so they may live in any
    -- schema on the search_path; discover across all schemas). They take no
    -- arguments, so an empty arg list is correct.
    FOR r IN
        SELECT n.nspname AS schema_name, p.proname AS func_name
        FROM pg_proc p
        JOIN pg_namespace n ON n.oid = p.pronamespace
        WHERE p.proname LIKE 'after_anything_function_%'
    LOOP
        EXECUTE format('DROP FUNCTION IF EXISTS %I.%I()', r.schema_name, r.func_name);
        RAISE NOTICE 'Dropped function %.%()', r.schema_name, r.func_name;
    END LOOP;
END $$;
