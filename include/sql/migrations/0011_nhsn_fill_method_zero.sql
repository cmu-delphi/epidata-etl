-- =============================================================================
-- 0011: nhsn fill_method 'source' -> 'zero' for geomapped geos
--
-- merge_nhsn_into_long_table stamped every row 'source', including
-- census_region and census_division, which run_geomap builds from state with
-- missing states zero-filled. The task now labels those geos 'zero', in line
-- with nssp, nndss and pophive. This migration rewrites the existing rows to
-- match so old and new versions share one key.
--
-- No collision check: nhsn never wrote 'zero' before this change, and the new
-- label is a function of geo_type, itself a PK column. If a stray 'zero' row
-- does exist, the PK raises and the transaction rolls back.
--
-- Triggers are disabled so the audit table does not record this as a new
-- version (it is a key rename, not a data change). The audit table is
-- rewritten directly for the same reason.
--
-- Run at merge time. Safe to re-run (WHERE clauses are no-ops once applied).
-- TRIGGER USER, not ALL: the FK system trigger needs superuser to disable.
-- The trigger toggles live inside the transaction so an abort leaves the
-- triggers enabled. VACUUM cannot run inside a transaction, so it follows
-- the COMMIT.
--
-- Afterwards, rebuild the nhsn metadata tables: run the refresh_metadata_tables
-- utility DAG with dag_schema = nhsn (other params at their defaults). Until
-- then the metadata still lists census geos as 'source' (see AGENTS.md).
-- =============================================================================

BEGIN;

ALTER TABLE nhsn_versioned.main DISABLE TRIGGER USER;

UPDATE nhsn_versioned.main
    SET fill_method = 'zero'
    WHERE geo_type IN ('census_region', 'census_division') AND fill_method = 'source';
UPDATE nhsn_versioned.main_audit
    SET fill_method = 'zero'
    WHERE geo_type IN ('census_region', 'census_division') AND fill_method = 'source';

ALTER TABLE nhsn_versioned.main ENABLE TRIGGER USER;

COMMIT;

VACUUM (ANALYZE) nhsn_versioned.main;
VACUUM (ANALYZE) nhsn_versioned.main_audit;
