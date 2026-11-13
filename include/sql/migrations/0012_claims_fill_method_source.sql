-- =============================================================================
-- 0012: claims fill_method '' -> 'source' / 'zero'
--
-- censor_ratio_insert.sql stamped fill_method as '{{ params.fill_method }}',
-- but the claims DAG never passed that param, so Jinja rendered an empty
-- string. Every claims row therefore carries fill_method = ''. The SQL now
-- labels county and hrr rows 'source' (both come directly from raw columns)
-- and every geomapped geo 'zero' (missing counties are zero-filled by
-- map_count_like.sql). This migration rewrites
-- the existing rows to match so old and new versions share one key.
--
-- No collision check: every row is '' today and the PK already holds, and the
-- new label is a function of geo_type, itself a PK column. Two rows can only
-- collide after the rename if they collided before. If a stray 'source' or
-- 'zero' row does exist, the PK raises and the transaction rolls back.
--
-- Triggers are disabled so the audit tables do not record this as a new
-- version (it is a key rename, not a data change). The audit tables are
-- rewritten directly for the same reason.
--
-- Run at merge time. Safe to re-run (WHERE clauses are no-ops once applied).
-- On dev/prod the tables are billions of rows; run it through
-- `tools/raw_fixes/2026-10-08_claims_fill_method.py` instead, which applies the
-- same UPDATE in ctid batches with the fill_method indexes dropped and rebuilt.
-- TRIGGER USER, not ALL: the FK system trigger needs superuser to disable.
-- The trigger toggles live inside the transaction so an abort leaves the
-- triggers enabled. VACUUM cannot run inside a transaction, so it follows
-- the COMMIT.
-- =============================================================================

BEGIN;

ALTER TABLE claims_data_versioned.inpatient_adm DISABLE TRIGGER USER;
ALTER TABLE claims_data_versioned.outpatient_ov DISABLE TRIGGER USER;

UPDATE claims_data_versioned.inpatient_adm
    SET fill_method = CASE WHEN geo_type IN ('county', 'hrr') THEN 'source' ELSE 'zero' END
    WHERE fill_method = '';
UPDATE claims_data_versioned.inpatient_adm_audit
    SET fill_method = CASE WHEN geo_type IN ('county', 'hrr') THEN 'source' ELSE 'zero' END
    WHERE fill_method = '';
UPDATE claims_data_versioned.outpatient_ov
    SET fill_method = CASE WHEN geo_type IN ('county', 'hrr') THEN 'source' ELSE 'zero' END
    WHERE fill_method = '';
UPDATE claims_data_versioned.outpatient_ov_audit
    SET fill_method = CASE WHEN geo_type IN ('county', 'hrr') THEN 'source' ELSE 'zero' END
    WHERE fill_method = '';

ALTER TABLE claims_data_versioned.inpatient_adm ENABLE TRIGGER USER;
ALTER TABLE claims_data_versioned.outpatient_ov ENABLE TRIGGER USER;

COMMIT;

-- Every row was rewritten, so reclaim the dead tuples and refresh stats.
VACUUM (ANALYZE) claims_data_versioned.inpatient_adm;
VACUUM (ANALYZE) claims_data_versioned.inpatient_adm_audit;
VACUUM (ANALYZE) claims_data_versioned.outpatient_ov;
VACUUM (ANALYZE) claims_data_versioned.outpatient_ov_audit;
