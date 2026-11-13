-- =============================================================================
-- 0007: drop the dead *_audit_indexed_keys indices across all versioned schemas
--
-- Every audit table carries an audit_indexed_keys index covering
--   (primary_keys..., report_ts_nominal_start, report_ts_actual,
--    pipeline_run_id, command).
-- It is only read by ad-hoc audit-history lookups, but the audit statement
-- triggers write to it on every ingest INSERT and UPDATE, so it is maintained
-- on the hottest write path across every source.
--
-- Measured on the pipeline database, all twelve are dead weight:
--
--   schema.audit_table                              size     idx_scan
--   claims_data_versioned.outpatient_ov_audit       578 GB   0
--   nssp_versioned.main_audit                        68 GB   0
--   claims_data_versioned.inpatient_adm_audit        62 GB   0
--   nickel_versioned.main_audit                      23 GB   0
--   nwss_versioned.main_audit                        11 GB   0
--   pophive_versioned.main_audit                   2795 MB   0
--   nhsn_versioned.main_audit                      2626 MB   0
--   nwss_versioned.aux_data_audit                  2508 MB   0
--   nchs_mortality_versioned.main_audit             296 MB   0
--   sleepcycle_versioned.main_audit                 213 MB   0
--   va_respiratory_versioned.main_audit             113 MB   0
--   nrevss_versioned.main_audit                      48 MB   0
--                                            total  749 GB   0
--
-- The sibling audit index audit_pipeline_run_id had 16k+ scans over the same
-- stats window, confirming the 0-scan counts reflect real disuse, not a reset.
-- audit_pipeline_run_id backs the DELETE FROM versioning.pipeline_runs cascade
-- and is left in place.
--
-- initialize.sql and build_versioning_indices no longer create these indices;
-- rebuild one on demand with the build_audit_table_indices utility DAG if a
-- forensic audit-history lookup is ever needed.
--
-- Run at merge time against the pipeline database.
-- Safe to re-run (DROP INDEX CONCURRENTLY IF EXISTS).
-- Note: CONCURRENTLY cannot run inside a transaction block; run these
-- statements outside of BEGIN/COMMIT.
-- =============================================================================

DROP INDEX CONCURRENTLY IF EXISTS claims_data_versioned.outpatient_ov_audit_indexed_keys;
DROP INDEX CONCURRENTLY IF EXISTS nssp_versioned.main_audit_indexed_keys;
DROP INDEX CONCURRENTLY IF EXISTS claims_data_versioned.inpatient_adm_audit_indexed_keys;
DROP INDEX CONCURRENTLY IF EXISTS nickel_versioned.main_audit_indexed_keys;
DROP INDEX CONCURRENTLY IF EXISTS nwss_versioned.main_audit_indexed_keys;
DROP INDEX CONCURRENTLY IF EXISTS pophive_versioned.main_audit_indexed_keys;
DROP INDEX CONCURRENTLY IF EXISTS nhsn_versioned.main_audit_indexed_keys;
DROP INDEX CONCURRENTLY IF EXISTS nwss_versioned.aux_data_audit_indexed_keys;
DROP INDEX CONCURRENTLY IF EXISTS nchs_mortality_versioned.main_audit_indexed_keys;
DROP INDEX CONCURRENTLY IF EXISTS sleepcycle_versioned.main_audit_indexed_keys;
DROP INDEX CONCURRENTLY IF EXISTS va_respiratory_versioned.main_audit_indexed_keys;
DROP INDEX CONCURRENTLY IF EXISTS nrevss_versioned.main_audit_indexed_keys;
DROP INDEX CONCURRENTLY IF EXISTS rvdss_versioned.main_audit_indexed_keys;
