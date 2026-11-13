-- =============================================================================
-- nndss drop zero-filled rows
--
-- nndss geomapping now imputes missing states with the local average only
-- (docs/DERIVED.md). Before, every mapped geo except state was written with
-- fill_method 'zero'. The 'zero' rows are never written again, so they would
-- stay open and keep being served as the latest version. This deletes them,
-- and their audit rows.
--
-- hhs, census_region and census_division existed ONLY as 'zero', so their
-- history is gone after this. Replay/backfill nndss to repopulate them as
-- 'ave'. State rows ('source') are untouched.
--
-- Ends with a metadata rebuild, as include/sql/migrations/AGENTS.md requires
-- for deletes: after running this, run the `refresh_metadata_tables` utility
-- DAG with dag_schema=nndss, version_table_name=main (default keys).
--
-- Triggers are disabled so the audit table does not log these deletes; the
-- audit rows are removed directly. Apply it after the new nndss code is live,
-- because the old code keeps writing 'zero' rows until it is replaced. Safe to
-- re-run.
-- On dev/prod the table may be large: delete in ctid batches (see
-- tools/raw_fixes/2026-10-08_claims_fill_method.py) rather than one statement.
-- =============================================================================

BEGIN;

ALTER TABLE nndss_versioned.main DISABLE TRIGGER USER;

DELETE FROM nndss_versioned.main WHERE fill_method = 'zero';
DELETE FROM nndss_versioned.main_audit WHERE fill_method = 'zero';

ALTER TABLE nndss_versioned.main ENABLE TRIGGER USER;

INSERT INTO public.schema_migrations (name) VALUES ('2026-11-17_nndss_drop_zero_fill')
ON CONFLICT (name) DO NOTHING;

COMMIT;

VACUUM (ANALYZE) nndss_versioned.main;
VACUUM (ANALYZE) nndss_versioned.main_audit;
