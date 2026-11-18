-- migrate: after=rebuild_versioning_views
--
-- Normalize varchar/varchar(n) columns to `text` in place on the existing
-- versioned tables. There is no behavioural difference between the two in
-- Postgres; dropping the length cap removes a class of silent truncation/insert
-- failures, so we standardize on `text`.
--
-- This file does only the part that must happen in the migration's locked
-- transaction: drop the dependent matviews, then alter the columns. A
-- type-change ALTER raises "cannot alter type of a column used by a view or
-- rule" whenever a matview references the column -- even when the type is
-- unchanged -- so the views have to go first. Recreating them is delegated to
-- `rebuild_versioning_views` (the `-- migrate: after=` directive above): it
-- rebuilds every view from the same canonical definitions the pipelines use,
-- so we don't transcribe view bodies or lose the metadata indexes here.
--
-- We don't assume dev == prod, so each table gets the full key-column set;
-- altering an already-`text` column is a no-op. `pg_temp.to_text` skips a table
-- absent on this deployment and any column the table doesn't have, so the same
-- uniform set applies across pipelines with slightly different shapes. Matview
-- drops are `IF EXISTS` for the same reason.
--
-- The runner holds the exclusive `delphi_versioning_initialize` advisory lock and
-- wraps this file in one transaction, so no lock statement here.

CREATE FUNCTION pg_temp.to_text(tbl text, cols text[]) RETURNS void LANGUAGE plpgsql AS $fn$
DECLARE
    rel regclass := to_regclass(tbl);
    col text;
BEGIN
    IF rel IS NULL THEN
        RETURN;
    END IF;
    FOREACH col IN ARRAY cols LOOP
        IF EXISTS (SELECT 1 FROM pg_attribute
                   WHERE attrelid = rel AND attname = col AND attnum > 0 AND NOT attisdropped) THEN
            EXECUTE format('ALTER TABLE %s ALTER COLUMN %I TYPE text', tbl, col);
        END IF;
    END LOOP;
END;
$fn$;

-- =========================== nssp ===========================================
DROP MATERIALIZED VIEW IF EXISTS nssp_versioned.main_latest;
DROP MATERIALIZED VIEW IF EXISTS nssp_versioned.metadata_main_time_value;
DROP MATERIALIZED VIEW IF EXISTS nssp_versioned.metadata_main_all_versions;
DROP MATERIALIZED VIEW IF EXISTS nssp_versioned.metadata_main_other_keys;
DROP MATERIALIZED VIEW IF EXISTS nssp_versioned.metadata_main_coverage_crossref;
SELECT pg_temp.to_text('nssp_versioned.main',       ARRAY['signal','geo_type','geo_value','fill_method','comments']);
SELECT pg_temp.to_text('nssp_versioned.main_audit', ARRAY['signal','geo_type','geo_value','fill_method','comments']);

-- =========================== nhsn ===========================================
DROP MATERIALIZED VIEW IF EXISTS nhsn_versioned.main_latest;
DROP MATERIALIZED VIEW IF EXISTS nhsn_versioned.metadata_main_time_value;
DROP MATERIALIZED VIEW IF EXISTS nhsn_versioned.metadata_main_all_versions;
DROP MATERIALIZED VIEW IF EXISTS nhsn_versioned.metadata_main_other_keys;
DROP MATERIALIZED VIEW IF EXISTS nhsn_versioned.metadata_main_coverage_crossref;
SELECT pg_temp.to_text('nhsn_versioned.main',       ARRAY['signal','geo_type','geo_value','fill_method','comments']);
SELECT pg_temp.to_text('nhsn_versioned.main_audit', ARRAY['signal','geo_type','geo_value','fill_method','comments']);

-- =========================== pophive (extra age_group key) ==================
DROP MATERIALIZED VIEW IF EXISTS pophive_versioned.main_latest;
DROP MATERIALIZED VIEW IF EXISTS pophive_versioned.metadata_main_time_value;
DROP MATERIALIZED VIEW IF EXISTS pophive_versioned.metadata_main_all_versions;
DROP MATERIALIZED VIEW IF EXISTS pophive_versioned.metadata_main_other_keys;
DROP MATERIALIZED VIEW IF EXISTS pophive_versioned.metadata_main_coverage_crossref;
SELECT pg_temp.to_text('pophive_versioned.main',       ARRAY['signal','geo_type','geo_value','age_group','fill_method','comments']);
SELECT pg_temp.to_text('pophive_versioned.main_audit', ARRAY['signal','geo_type','geo_value','age_group','fill_method','comments']);

-- =========================== nwss (standard main + wide aux_data) ===========
DROP MATERIALIZED VIEW IF EXISTS nwss_versioned.main_latest;
DROP MATERIALIZED VIEW IF EXISTS nwss_versioned.metadata_main_time_value;
DROP MATERIALIZED VIEW IF EXISTS nwss_versioned.metadata_main_all_versions;
DROP MATERIALIZED VIEW IF EXISTS nwss_versioned.metadata_main_other_keys;
DROP MATERIALIZED VIEW IF EXISTS nwss_versioned.metadata_main_coverage_crossref;
DROP MATERIALIZED VIEW IF EXISTS nwss_versioned.aux_data_latest;
SELECT pg_temp.to_text('nwss_versioned.main',       ARRAY['signal','geo_type','geo_value','fill_method','comments']);
SELECT pg_temp.to_text('nwss_versioned.main_audit', ARRAY['signal','geo_type','geo_value','fill_method','comments']);
-- aux_data: every string column (already-`text` ones are no-ops; `comments` is
-- the real conversion). command (char(1)) and numeric/bool/ts columns left alone.
SELECT pg_temp.to_text('nwss_versioned.aux_data', ARRAY[
    'nwss_source','geo_value','sample_index','pcr_target','state_territory','county_fips',
    'counties_served','sample_type','sample_matrix','sample_location','concentration_method',
    'pcr_type','extraction_method','pcr_gene_target_agg','pcr_target_units','hum_frac_target_mic',
    'hum_frac_mic_unit','rec_eff_target_name','rec_eff_spike_matrix','comments']);
SELECT pg_temp.to_text('nwss_versioned.aux_data_audit', ARRAY[
    'nwss_source','geo_value','sample_index','pcr_target','state_territory','county_fips',
    'counties_served','sample_type','sample_matrix','sample_location','concentration_method',
    'pcr_type','extraction_method','pcr_gene_target_agg','pcr_target_units','hum_frac_target_mic',
    'hum_frac_mic_unit','rec_eff_target_name','rec_eff_spike_matrix','comments']);

-- =========================== claims (schema claims_data_versioned) ==========
DROP MATERIALIZED VIEW IF EXISTS claims_data_versioned.inpatient_adm_latest;
DROP MATERIALIZED VIEW IF EXISTS claims_data_versioned.metadata_inpatient_adm_time_value;
DROP MATERIALIZED VIEW IF EXISTS claims_data_versioned.metadata_inpatient_adm_all_versions;
DROP MATERIALIZED VIEW IF EXISTS claims_data_versioned.metadata_inpatient_adm_other_keys;
DROP MATERIALIZED VIEW IF EXISTS claims_data_versioned.metadata_inpatient_adm_coverage_crossref;
DROP MATERIALIZED VIEW IF EXISTS claims_data_versioned.outpatient_ov_latest;
DROP MATERIALIZED VIEW IF EXISTS claims_data_versioned.metadata_outpatient_ov_time_value;
DROP MATERIALIZED VIEW IF EXISTS claims_data_versioned.metadata_outpatient_ov_all_versions;
DROP MATERIALIZED VIEW IF EXISTS claims_data_versioned.metadata_outpatient_ov_other_keys;
DROP MATERIALIZED VIEW IF EXISTS claims_data_versioned.metadata_outpatient_ov_coverage_crossref;
SELECT pg_temp.to_text('claims_data_versioned.inpatient_adm',       ARRAY['signal','geo_type','geo_value','fill_method','comments']);
SELECT pg_temp.to_text('claims_data_versioned.inpatient_adm_audit', ARRAY['signal','geo_type','geo_value','fill_method','comments']);
SELECT pg_temp.to_text('claims_data_versioned.outpatient_ov',       ARRAY['signal','geo_type','geo_value','fill_method','comments']);
SELECT pg_temp.to_text('claims_data_versioned.outpatient_ov_audit', ARRAY['signal','geo_type','geo_value','fill_method','comments']);
