-- =============================================================================
-- 0009: add pipeline_runs.started_at and pipeline_runs.finished_at
--
-- pipeline_runs now records three times (docs/REPORT_TIME.md):
-- - report_ts_actual: when Delphi pulled the file, read from the S3 key.
-- - started_at: when the ingest started (ingest-setup.sql).
-- - finished_at: when the ingest committed (run_versioning_ingest). NULL means
--   the run is in flight or died before committing. cast-api uses
--   MAX(finished_at) as its cache-invalidation marker.
--
-- Older runs stored the ingest start in report_ts_actual, so both new columns
-- copy it. Their report_ts_actual stays as is, matching the versioned rows
-- those runs wrote, until a backfill replaces them. Run the
-- cleanup_pipeline_runs DAG first so orphaned rows are not marked finished.
--
-- Run at merge time against the pipeline database. Safe to re-run.
-- =============================================================================

ALTER TABLE versioning.pipeline_runs
    ADD COLUMN IF NOT EXISTS started_at TIMESTAMP,
    ADD COLUMN IF NOT EXISTS finished_at TIMESTAMP;

UPDATE versioning.pipeline_runs
    SET started_at = report_ts_actual
    WHERE started_at IS NULL;

UPDATE versioning.pipeline_runs
    SET finished_at = report_ts_actual
    WHERE finished_at IS NULL;
