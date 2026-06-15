-- =============================================================================
-- 0001: normalize nwss_source casing in versioned tables
--
-- The NWSS pipeline ingested ~3 days of data (2026-02-25 to 2026-02-27) with
-- lowercase/abbreviated source values before the normalization CASE mapping was
-- added to normalize_wastewater_table.sql. This migration renames those values
-- to match the current form.
--
-- Mapping applied:
--   cdc_biobot to CDC_Biobot
--   cdc_verily to CDC_Verily
--   state_territory to State_Territory
--   wws to WastewaterSCAN
--
-- Run at merge time. Safe to re-run (WHERE clause is a no-op if already applied).
-- =============================================================================


-- Disable triggers so the audit table and _latest materialized view are not
-- updated for this correction (it is a data-quality fix, not a new version).
ALTER TABLE nwss_versioned.main DISABLE TRIGGER ALL;
ALTER TABLE nwss_versioned.aux_data DISABLE TRIGGER ALL;

BEGIN;

-- Verify no PK conflicts before touching anything.
-- Must return 0 rows — if it returns any, stop and investigate.
DO $$
DECLARE
    conflict_count int;
BEGIN
    SELECT COUNT(*) INTO conflict_count
    FROM nwss_versioned.main m_old
    JOIN nwss_versioned.main m_new
      ON m_new.nwss_source = CASE m_old.nwss_source
             WHEN 'cdc_biobot' THEN 'CDC_Biobot'
             WHEN 'cdc_verily' THEN 'CDC_Verily'
             WHEN 'state_territory' THEN 'State_Territory'
             WHEN 'wws' THEN 'WastewaterSCAN'
         END
     AND m_new.pcr_target = m_old.pcr_target
     AND m_new.signal = m_old.signal
     AND m_new.geo_type = m_old.geo_type
     AND m_new.geo_value = m_old.geo_value
     AND m_new.fill_method = m_old.fill_method
     AND m_new.time_value = m_old.time_value
     AND m_new.sample_index = m_old.sample_index
     AND m_new.report_ts_nominal_start = m_old.report_ts_nominal_start
    WHERE m_old.nwss_source IN ('cdc_biobot', 'cdc_verily', 'state_territory', 'wws');

    IF conflict_count > 0 THEN
        RAISE EXCEPTION
            '% PK conflict(s) detected — migration aborted. Investigate before proceeding.',
            conflict_count;
    END IF;
END $$;

UPDATE nwss_versioned.main
SET nwss_source = CASE nwss_source
    WHEN 'cdc_biobot' THEN 'CDC_Biobot'
    WHEN 'cdc_verily' THEN 'CDC_Verily'
    WHEN 'state_territory' THEN 'State_Territory'
    WHEN 'wws' THEN 'WastewaterSCAN'
END
WHERE nwss_source IN ('cdc_biobot', 'cdc_verily', 'state_territory', 'wws');

UPDATE nwss_versioned.aux_data
SET nwss_source = CASE nwss_source
    WHEN 'cdc_biobot' THEN 'CDC_Biobot'
    WHEN 'cdc_verily' THEN 'CDC_Verily'
    WHEN 'state_territory' THEN 'State_Territory'
    WHEN 'wws' THEN 'WastewaterSCAN'
END
WHERE nwss_source IN ('cdc_biobot', 'cdc_verily', 'state_territory', 'wws');

COMMIT;


-- Re-enable triggers.
ALTER TABLE nwss_versioned.main ENABLE TRIGGER ALL;
ALTER TABLE nwss_versioned.aux_data ENABLE TRIGGER ALL;


-- Manually refresh the _latest materialized views since triggers were disabled.
REFRESH MATERIALIZED VIEW CONCURRENTLY nwss_versioned.main_latest;
REFRESH MATERIALIZED VIEW CONCURRENTLY nwss_versioned.aux_data_latest;
