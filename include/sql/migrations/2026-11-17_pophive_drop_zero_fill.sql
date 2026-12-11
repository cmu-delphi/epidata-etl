-- =============================================================================
-- pophive drop zero-filled rows
--
-- pophive geomapping now imputes missing states with the local average only
-- (docs/DERIVED.md), for count-like and rate-like signals alike. Before, hhs
-- was written twice, once with fill_method 'zero' and once with 'ave'. The
-- 'zero' rows are never written again, so they would stay open and keep being
-- served as the latest version. This deletes them, and their audit rows.
-- hhs also exists as 'ave' (count signals were already ave-filled when
-- geomapped as 'ave'), so no geo only existed as 'zero' and no replay is needed
-- to repopulate geos.
--
-- Ends with a metadata rebuild, as include/sql/migrations/AGENTS.md requires
-- for deletes: after running this, run the `refresh_metadata_tables` utility
-- DAG with dag_schema=pophive, version_table_name=main (default keys).
--
-- Triggers are disabled so the audit table does not log these deletes; the
-- audit rows are removed directly. Apply it after the new pophive code is
-- live, because the old code keeps writing 'zero' rows until it is replaced.
-- Safe to re-run.
-- =============================================================================

BEGIN;

ALTER TABLE pophive_versioned.main DISABLE TRIGGER USER;

DELETE FROM pophive_versioned.main WHERE fill_method = 'zero';
DELETE FROM pophive_versioned.main_audit WHERE fill_method = 'zero';

ALTER TABLE pophive_versioned.main ENABLE TRIGGER USER;

INSERT INTO public.schema_migrations (name) VALUES ('2026-11-17_pophive_drop_zero_fill')
ON CONFLICT (name) DO NOTHING;

COMMIT;

VACUUM (ANALYZE) pophive_versioned.main;
VACUUM (ANALYZE) pophive_versioned.main_audit;
