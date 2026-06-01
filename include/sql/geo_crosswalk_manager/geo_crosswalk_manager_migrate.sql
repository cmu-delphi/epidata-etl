-- Add census region/division name columns introduced alongside census_region and census_division.
-- Safe to re-run (IF NOT EXISTS).
ALTER TABLE {{ params.schema_name }}.crosswalk_data
    ADD COLUMN IF NOT EXISTS census_region TEXT,
    ADD COLUMN IF NOT EXISTS census_division TEXT,
    ADD COLUMN IF NOT EXISTS census_region_name TEXT,
    ADD COLUMN IF NOT EXISTS census_division_name TEXT;
