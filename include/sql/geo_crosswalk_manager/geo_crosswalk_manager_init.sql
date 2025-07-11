-- During testing you will want this, if you change schema of the tables below.
-- DROP SCHEMA IF EXISTS {{ params.schema_name }} CASCADE;
-- Schema
CREATE SCHEMA IF NOT EXISTS {{ params.schema_name }};

-- Load table
-- This is the raw table that is used to load data from source. We truncate it
-- before each load.
CREATE TABLE IF NOT EXISTS {{ params.schema_name }}.crosswalk_raw (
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
    population BIGINT NOT NULL
);

-- Versioned table
-- This is the table that contains the crosswalk data. It is versioned so that
-- we can track changes to the crosswalk over time.
CREATE TABLE IF NOT EXISTS {{ params.schema_name }}.crosswalk_versions (
    version_id SERIAL PRIMARY KEY,
    version_name VARCHAR(50) NOT NULL UNIQUE, -- "v2023_q4", etc.
    source_file VARCHAR(255),
    source_file_etag VARCHAR(255),
    created_timestamp TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- Core crosswalk data (one row per zip-county combo per version)
CREATE TABLE IF NOT EXISTS {{ params.schema_name }}.crosswalk_data (
    id SERIAL PRIMARY KEY,
    version_id INTEGER NOT NULL REFERENCES {{ params.schema_name }}.crosswalk_versions(version_id),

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

-- Materialized view for "latest"
CREATE MATERIALIZED VIEW IF NOT EXISTS {{ params.schema_name }}.crosswalk_latest AS
SELECT cd.*
FROM {{ params.schema_name }}.crosswalk_data cd
JOIN (
    SELECT version_id, MAX(created_timestamp) AS max_created_timestamp
    FROM {{ params.schema_name }}.crosswalk_versions
    GROUP BY version_id
) cv ON cd.version_id = cv.version_id
WHERE cv.version_id = cd.version_id;
