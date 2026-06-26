-- An old migration from February 2026, here for posterity.
-- Migrate existing tables that predate this column.
ALTER TABLE {{ params.pipeline_run_schema }}.pipeline_runs
    ADD COLUMN IF NOT EXISTS version_table_name TEXT;
UPDATE {{ params.pipeline_run_schema }}.pipeline_runs
    SET version_table_name = CASE
        WHEN raw_file_name LIKE '%inpatient_adm%' THEN 'inpatient'
        WHEN raw_file_name LIKE '%outpatient_ov%' THEN 'outpatient'
        ELSE 'main'
    END
    WHERE version_table_name IS NULL;
ALTER TABLE {{ params.pipeline_run_schema }}.pipeline_runs
    ALTER COLUMN version_table_name SET NOT NULL,
    ALTER COLUMN version_table_name SET DEFAULT 'main';
ALTER TABLE {{ params.pipeline_run_schema }}.pipeline_runs
    ADD COLUMN IF NOT EXISTS dag_run_id TEXT;
