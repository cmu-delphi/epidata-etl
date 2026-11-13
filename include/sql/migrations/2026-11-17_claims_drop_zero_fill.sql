-- =============================================================================
-- claims drop zero-filled rows
--
-- claims geomapping now imputes missing counties with the local average only
-- (docs/DERIVED.md), for the count signals too. Before, every geomapped geo
-- (msa, hhs, state, census_region, census_division, nation) was written with
-- fill_method 'zero'. The new code writes those geos as 'ave' instead. The
-- 'zero' rows are never written again, so they would stay open and keep being
-- served as the latest version. This deletes them, and their audit rows, from
-- both versioned tables.
--
-- Every geomapped geo existed ONLY as 'zero', so after this runs those geos
-- have no rows until a replay/backfill of the claims DAG repopulates them as
-- 'ave'. Run the backfill (claims_data_backfill_asset over the full range,
-- skip_already_loaded off) after the new code is live. county and hrr ('source')
-- are untouched.
--
-- Ends with a metadata rebuild, as include/sql/migrations/AGENTS.md requires
-- for deletes: after running this, run the `refresh_metadata_tables` utility
-- DAG with dag_schema=claims_data_versioned, once for version_table_name=
-- inpatient_adm and once for version_table_name=outpatient_ov (default keys).
--
-- Triggers are disabled so the audit tables do not log these deletes; the
-- audit rows are removed directly. Apply it after the new claims code is live,
-- because the old code keeps writing 'zero' rows until it is replaced. Safe to
-- re-run.
-- On dev/prod the tables are billions of rows: delete in ctid batches (see
-- tools/raw_fixes/2026-10-08_claims_fill_method.py) rather than one statement.
-- =============================================================================

BEGIN;

ALTER TABLE claims_data_versioned.inpatient_adm DISABLE TRIGGER USER;
ALTER TABLE claims_data_versioned.outpatient_ov DISABLE TRIGGER USER;

DELETE FROM claims_data_versioned.inpatient_adm WHERE fill_method = 'zero';
DELETE FROM claims_data_versioned.inpatient_adm_audit WHERE fill_method = 'zero';
DELETE FROM claims_data_versioned.outpatient_ov WHERE fill_method = 'zero';
DELETE FROM claims_data_versioned.outpatient_ov_audit WHERE fill_method = 'zero';

ALTER TABLE claims_data_versioned.inpatient_adm ENABLE TRIGGER USER;
ALTER TABLE claims_data_versioned.outpatient_ov ENABLE TRIGGER USER;

INSERT INTO public.schema_migrations (name) VALUES ('2026-11-17_claims_drop_zero_fill')
ON CONFLICT (name) DO NOTHING;

COMMIT;

VACUUM (ANALYZE) claims_data_versioned.inpatient_adm;
VACUUM (ANALYZE) claims_data_versioned.inpatient_adm_audit;
VACUUM (ANALYZE) claims_data_versioned.outpatient_ov;
VACUUM (ANALYZE) claims_data_versioned.outpatient_ov_audit;
