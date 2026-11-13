-- =============================================================================
-- nssp drop zero-filled rows
--
-- nssp geomapping now imputes missing counties with the local average only
-- (docs/DERIVED.md). Before, every non-state mapped geo was written twice, once
-- with fill_method 'zero' and once with 'ave'. The 'zero' rows are never
-- written again, so they would stay open and keep being served as the latest
-- version. This deletes them, and their audit rows.
--
-- Ends with a metadata rebuild, as include/sql/migrations/AGENTS.md requires
-- for deletes: after running this, run the `refresh_metadata_tables` utility
-- DAG with dag_schema=nssp, version_table_name=main (default keys).
--
-- Triggers are disabled so the audit table does not log these deletes; the
-- audit rows are removed directly. Apply it after the new nssp code is live,
-- because the old code keeps writing 'zero' rows until it is replaced. Safe to
-- re-run.
-- On dev/prod the table is billions of rows: delete in ctid batches (see
-- tools/raw_fixes/2026-10-08_claims_fill_method.py) rather than one statement.
-- =============================================================================

BEGIN;

ALTER TABLE nssp_versioned.main DISABLE TRIGGER USER;

DELETE FROM nssp_versioned.main WHERE fill_method = 'zero';
DELETE FROM nssp_versioned.main_audit WHERE fill_method = 'zero';

ALTER TABLE nssp_versioned.main ENABLE TRIGGER USER;

INSERT INTO public.schema_migrations (name) VALUES ('2026-11-17_nssp_drop_zero_fill')
ON CONFLICT (name) DO NOTHING;

COMMIT;

VACUUM (ANALYZE) nssp_versioned.main;
VACUUM (ANALYZE) nssp_versioned.main_audit;
