-- Future proofing this system, by adding this script that we can use
-- to add new columns to the crosswalk_data table. Not currently in use.
BEGIN;

-- 1. Add new column(s) to existing table
ALTER TABLE {{ params.schema_name }}.crosswalk_data
ADD COLUMN IF NOT EXISTS {{ params.new_column }} VARCHAR(200);

-- 2. Update the unique constraint to include new columns
ALTER TABLE {{ params.schema_name }}.crosswalk_data
DROP CONSTRAINT IF EXISTS crosswalk_data_unique;

ALTER TABLE {{ params.schema_name }}.crosswalk_data
ADD CONSTRAINT crosswalk_data_unique
UNIQUE(version_id, zip, county, state_abbr, state_name, state_num, cbsa, cbsa_type, hrr, hsa, hhs, {{ params.new_column }});

-- 3. Refresh materialized view to include new columns
REFRESH MATERIALIZED VIEW {{ params.schema_name }}.crosswalk_latest;

COMMIT;
