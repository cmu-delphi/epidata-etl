-- =============================================================================
-- nrevss drop zero-filled rows
--
-- nrevss census aggregation now imputes missing states with the local average
-- only (docs/DERIVED.md). Before, every census region/division signal was
-- written twice, once with fill_method 'zero' and once with 'ave'. The 'zero' rows are never
-- written again, so they would stay open and keep being served as the latest
-- version. This deletes them, and their audit rows.
--
-- A replay/backfill of recent files is advisable: any census geo/week that
-- only existed as 'zero' (no 'ave' twin) is lost until it is re-ingested.
--
-- Ends with a metadata rebuild, as include/sql/migrations/AGENTS.md requires
-- for deletes: after running this, run the `refresh_metadata_tables` utility
-- DAG with dag_schema=nrevss, version_table_name=main (default keys).
--
-- Triggers are disabled so the audit table does not log these deletes; the
-- audit rows are removed directly. Apply it after the new nrevss code is live,
-- because the old code keeps writing 'zero' rows until it is replaced. Safe to
-- re-run.
-- On dev/prod, delete in ctid batches (see tools/raw_fixes/2026-10-08_claims_fill_method.py)
-- if the single statement is too slow.
-- =============================================================================

BEGIN;

ALTER TABLE nrevss_versioned.main DISABLE TRIGGER USER;

DELETE FROM nrevss_versioned.main WHERE fill_method = 'zero';
DELETE FROM nrevss_versioned.main_audit WHERE fill_method = 'zero';

ALTER TABLE nrevss_versioned.main ENABLE TRIGGER USER;

INSERT INTO public.schema_migrations (name) VALUES ('2026-11-17_nrevss_drop_zero_fill')
ON CONFLICT (name) DO NOTHING;

COMMIT;

VACUUM (ANALYZE) nrevss_versioned.main;
VACUUM (ANALYZE) nrevss_versioned.main_audit;
