-- =============================================================================
-- nhsn drop zero-filled rows
--
-- nhsn geomapping now imputes missing states with the local average only
-- (docs/DERIVED.md). Before, census_region and census_division were written
-- with fill_method 'zero'. They are now written as 'ave', so the 'zero' rows
-- would stay open and keep being served as the latest version. This deletes
-- them, and their audit rows.
--
-- census_region and census_division existed ONLY as 'zero' (migration 0011
-- relabelled their history), so they are empty after this. Replay/backfill the
-- nhsn files (the nhsn_backfill_asset DAG) to repopulate them as 'ave'.
--
-- Ends with a metadata rebuild, as include/sql/migrations/AGENTS.md requires
-- for deletes: after running this, run the `refresh_metadata_tables` utility
-- DAG with dag_schema=nhsn, version_table_name=main (default keys).
--
-- Triggers are disabled so the audit table does not log these deletes; the
-- audit rows are removed directly. Apply it after the new nhsn code is live,
-- because the old code keeps writing 'zero' rows until it is replaced. Safe to
-- re-run.
-- On dev/prod the table can be huge: delete in ctid batches (see
-- tools/raw_fixes/2026-10-08_claims_fill_method.py) rather than one statement.
-- =============================================================================

BEGIN;

ALTER TABLE nhsn_versioned.main DISABLE TRIGGER USER;

DELETE FROM nhsn_versioned.main WHERE fill_method = 'zero';
DELETE FROM nhsn_versioned.main_audit WHERE fill_method = 'zero';

ALTER TABLE nhsn_versioned.main ENABLE TRIGGER USER;

INSERT INTO public.schema_migrations (name) VALUES ('2026-11-17_nhsn_drop_zero_fill')
ON CONFLICT (name) DO NOTHING;

COMMIT;

VACUUM (ANALYZE) nhsn_versioned.main;
VACUUM (ANALYZE) nhsn_versioned.main_audit;
