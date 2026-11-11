-- =============================================================================
-- 0016: nickel change format of signal names, e.g. "flu1_ed" -> "flu_pct_ed_7dav"
--
-- Safe to re-run (WHERE clauses are no-ops once applied).
-- 
-- Afterwards, rebuild the nickel metadata tables: run the refresh_metadata_tables
-- utility DAG with dag_schema = nickel_beta (other params set to defaults).
-- =============================================================================

BEGIN;

ALTER TABLE nickel_versioned.main DISABLE TRIGGER USER;

-- Should be (15 signals) * (2 tables) = 30 changes
UPDATE nickel_versioned.main
    SET signal = 'covid_pct_ed_7dav'
    WHERE signal = 'covid_ed';
UPDATE nickel_versioned.main_audit
    SET signal = 'covid_pct_ed_7dav'
    WHERE signal = 'covid_ed';
UPDATE nickel_versioned.main
    SET signal = 'covid_pct_ip_7dav'
    WHERE signal = 'covid_ip';
UPDATE nickel_versioned.main_audit
    SET signal = 'covid_pct_ip_7dav'
    WHERE signal = 'covid_ip';
UPDATE nickel_versioned.main
    SET signal = 'covid_pct_op_7dav'
    WHERE signal = 'covid_op';
UPDATE nickel_versioned.main_audit
    SET signal = 'covid_pct_op_7dav'
    WHERE signal = 'covid_op';

UPDATE nickel_versioned.main
    SET signal = 'flu_pct_ed_7dav'
    WHERE signal = 'flu1_ed';
UPDATE nickel_versioned.main_audit
    SET signal = 'flu_pct_ed_7dav'
    WHERE signal = 'flu1_ed';
UPDATE nickel_versioned.main
    SET signal = 'flu_pct_ip_7dav'
    WHERE signal = 'flu1_ip';
UPDATE nickel_versioned.main_audit
    SET signal = 'flu_pct_ip_7dav'
    WHERE signal = 'flu1_ip';
UPDATE nickel_versioned.main
    SET signal = 'flu_pct_op_7dav'
    WHERE signal = 'flu1_op';
UPDATE nickel_versioned.main_audit
    SET signal = 'flu_pct_op_7dav'
    WHERE signal = 'flu1_op';

UPDATE nickel_versioned.main
    SET signal = 'rsv_pct_ed_7dav'
    WHERE signal = 'rsv_ed';
UPDATE nickel_versioned.main_audit
    SET signal = 'rsv_pct_ed_7dav'
    WHERE signal = 'rsv_ed';
UPDATE nickel_versioned.main
    SET signal = 'rsv_pct_ip_7dav'
    WHERE signal = 'rsv_ip';
UPDATE nickel_versioned.main_audit
    SET signal = 'rsv_pct_ip_7dav'
    WHERE signal = 'rsv_ip';
UPDATE nickel_versioned.main
    SET signal = 'rsv_pct_op_7dav'
    WHERE signal = 'rsv_op';
UPDATE nickel_versioned.main_audit
    SET signal = 'rsv_pct_op_7dav'
    WHERE signal = 'rsv_op';

UPDATE nickel_versioned.main
    SET signal = 'diarrhea_pct_ed_7dav'
    WHERE signal = 'diarrhea_ed';
UPDATE nickel_versioned.main_audit
    SET signal = 'diarrhea_pct_ed_7dav'
    WHERE signal = 'diarrhea_ed';
UPDATE nickel_versioned.main
    SET signal = 'diarrhea_pct_ip_7dav'
    WHERE signal = 'diarrhea_ip';
UPDATE nickel_versioned.main_audit
    SET signal = 'diarrhea_pct_ip_7dav'
    WHERE signal = 'diarrhea_ip';
UPDATE nickel_versioned.main
    SET signal = 'diarrhea_pct_op_7dav'
    WHERE signal = 'diarrhea_op';
UPDATE nickel_versioned.main_audit
    SET signal = 'diarrhea_pct_op_7dav'
    WHERE signal = 'diarrhea_op';

UPDATE nickel_versioned.main
    SET signal = 'ari_pct_ed_7dav'
    WHERE signal = 'ari_ed';
UPDATE nickel_versioned.main_audit
    SET signal = 'ari_pct_ed_7dav'
    WHERE signal = 'ari_ed';
UPDATE nickel_versioned.main
    SET signal = 'ari_pct_ip_7dav'
    WHERE signal = 'ari_ip';
UPDATE nickel_versioned.main_audit
    SET signal = 'ari_pct_ip_7dav'
    WHERE signal = 'ari_ip';
UPDATE nickel_versioned.main
    SET signal = 'ari_pct_op_7dav'
    WHERE signal = 'ari_op';
UPDATE nickel_versioned.main_audit
    SET signal = 'ari_pct_op_7dav'
    WHERE signal = 'ari_op';

DELETE FROM nickel_versioned.main WHERE
      (starts_with(signal, "covid") and time_value < '2020-03-01'::DATE)
      OR time_value < '2015-01-01'::DATE;
DELETE FROM nickel_versioned.main_audit WHERE
      (starts_with(signal, "covid") and time_value < '2020-03-01'::DATE)
      OR time_value < '2015-01-01'::DATE;

ALTER TABLE nickel_versioned.main ENABLE TRIGGER USER;

COMMIT;

VACUUM (ANALYZE) nickel_versioned.main;
VACUUM (ANALYZE) nickel_versioned.main_audit;
