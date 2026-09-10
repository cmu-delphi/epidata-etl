-- =============================================================================
-- 0006: add API filter indices to nwss_versioned.aux_data
--
-- The API exposes pcr_gene_target_agg, state_territory, county_fips, and
-- counties_served as filterable columns on the aux_data table. Without indices
-- these filters require full table scans.
--
-- Going forward, aux_data_filter_indices.sql runs this idempotently on every
-- pipeline init. This migration backfills existing prod tables.
--
-- Run at merge time against the pipeline database.
-- Safe to re-run (IF NOT EXISTS).
-- Note: CONCURRENTLY cannot run inside a transaction block; run these
-- statements outside BEGIN/COMMIT.
-- =============================================================================

CREATE INDEX CONCURRENTLY IF NOT EXISTS aux_data_pcr_gene_target_agg
    ON nwss_versioned.aux_data (pcr_gene_target_agg);

CREATE INDEX CONCURRENTLY IF NOT EXISTS aux_data_state_territory
    ON nwss_versioned.aux_data (state_territory);

CREATE INDEX CONCURRENTLY IF NOT EXISTS aux_data_county_fips
    ON nwss_versioned.aux_data (county_fips);

CREATE INDEX CONCURRENTLY IF NOT EXISTS aux_data_counties_served
    ON nwss_versioned.aux_data (counties_served);

-- Partial index for as_of latest queries (open rows only).
CREATE INDEX CONCURRENTLY IF NOT EXISTS aux_data_as_of_open
    ON nwss_versioned.aux_data (report_ts_nominal_start)
    WHERE report_ts_nominal_end IS NULL;
