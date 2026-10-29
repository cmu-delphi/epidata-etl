-- =============================================================================
-- 0015: nrevss time_value TIMESTAMP -> DATE
--
-- nrevss incorrectly sets time_value as TIMESTAMP. Safe to re-run.
-- =============================================================================

BEGIN;

ALTER TABLE IF EXISTS nrevss_versioned.main ALTER COLUMN time_value TYPE DATE;
ALTER TABLE IF EXISTS nrevss_versioned.main_audit ALTER COLUMN time_value TYPE DATE;
ALTER TABLE IF EXISTS nrevss_versioned.metadata_main_time_value ALTER COLUMN time_value TYPE DATE;
ALTER TABLE IF EXISTS nrevss_versioned.metadata_main_coverage_crossref
    ALTER COLUMN min_time_value TYPE DATE,
    ALTER COLUMN max_time_value TYPE DATE;

-- The type change rewrites the tables, so there is nothing to vacuum.
ANALYZE nrevss_versioned.main;
ANALYZE nrevss_versioned.main_audit;

COMMIT;
