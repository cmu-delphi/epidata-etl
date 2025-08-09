-- During testing you will want this, if you change schema of the tables below.
-- DROP SCHEMA IF EXISTS {{ params.schema_name }} CASCADE;
-- Schema
CREATE SCHEMA IF NOT EXISTS {{ params.schema_name }};

-- Versioned table
-- This is the table that contains the crosswalk data. It is versioned so that
-- we can track changes to the crosswalk over time.
CREATE TABLE IF NOT EXISTS {{ params.schema_name }}.crosswalk_versions (
    version_id integer PRIMARY KEY, -- e.g. "20230102"
    source_file VARCHAR(255),
    source_file_etag VARCHAR(255),
    created_timestamp TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- Core crosswalk data (one row per zip-county combo per version)
CREATE TABLE IF NOT EXISTS {{ params.schema_name }}.crosswalk_data (
    version_id integer NOT NULL REFERENCES {{ params.schema_name }}.crosswalk_versions(version_id),
    -- Geographic identifiers
    county VARCHAR(200),
    zip VARCHAR(200),
    state_abbr VARCHAR(200),
    state_name VARCHAR(200),
    state_num VARCHAR(200),
    -- Metropolitan areas
    cbsa VARCHAR(200),
    cbsa_type VARCHAR(200),
    -- Health regions
    hrr VARCHAR(200),
    hsa VARCHAR(200),
    hhs VARCHAR(200),
    -- Additional info
    county_name VARCHAR(200),
    zip_name VARCHAR(200),
    cbsa_name VARCHAR(200),
    hsa_name VARCHAR(200),
    hrr_name VARCHAR(200),
    -- Population
    population BIGINT NOT NULL,

    -- Enforce one record per geo combo per version
    UNIQUE(version_id, zip, county, state_abbr, state_num, cbsa, cbsa_type, hrr, hsa, hhs)
);
