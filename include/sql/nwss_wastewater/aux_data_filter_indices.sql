-- Indices for API-filterable value columns on nwss_versioned.aux_data.
-- Idempotent; runs after versioning setup on every deploy and on fresh envs.
CREATE INDEX IF NOT EXISTS aux_data_pcr_gene_target_agg
    ON nwss_versioned.aux_data (pcr_gene_target_agg);

CREATE INDEX IF NOT EXISTS aux_data_state_territory
    ON nwss_versioned.aux_data (state_territory);

CREATE INDEX IF NOT EXISTS aux_data_county_fips
    ON nwss_versioned.aux_data (county_fips);

CREATE INDEX IF NOT EXISTS aux_data_counties_served
    ON nwss_versioned.aux_data (counties_served);

-- Partial index for as_of latest queries (open rows only).
-- Much smaller than a full-table index since it only covers rows where
-- report_ts_nominal_end IS NULL.
CREATE INDEX IF NOT EXISTS aux_data_as_of_open
    ON nwss_versioned.aux_data (report_ts_nominal_start)
    WHERE report_ts_nominal_end IS NULL;
