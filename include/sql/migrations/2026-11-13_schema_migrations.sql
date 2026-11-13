-- =============================================================================
-- create public.schema_migrations to record which migrations ran on a database
--
-- Each migration ends with an INSERT of its own file name, in the same
-- transaction as its changes. This one backfills the migrations that were
-- applied before the table existed. Their applied_at is NULL because the
-- dates differ by environment and were mostly not recorded.
--
-- The removed nickel and quartz schema renames (formerly 0013 and 0014) are
-- not backfilled; see README.md.
--
-- Safe to re-run.
-- =============================================================================

BEGIN;

CREATE TABLE IF NOT EXISTS public.schema_migrations (
    name TEXT PRIMARY KEY,
    applied_at TIMESTAMPTZ DEFAULT now()
);

INSERT INTO public.schema_migrations (name, applied_at) VALUES
    ('2026-06-15_nwss_normalize_source_casing', NULL),
    ('2026-06-22_varchar_to_text', NULL),
    ('2026-06-26_pipeline_runs_extend', NULL),
    ('2026-07-21_drop_latest_refresh_triggers', NULL),
    ('2026-08-10_enable_pgcrypto', NULL),
    ('2026-09-09_drop_dead_audit_indexed_keys', NULL),
    ('2026-09-09_nwss_aux_data_filter_indices', NULL),
    ('2026-09-10_drop_latest_matviews', NULL),
    ('2026-09-21_claims_fill_method_source', NULL),
    ('2026-10-01_metadata_matviews_to_tables', NULL),
    ('2026-10-01_pipeline_runs_started_finished_at', NULL),
    ('2026-10-05_nhsn_fill_method_zero', NULL),
    ('2026-10-28_nrevss_time_value_date', NULL)
ON CONFLICT (name) DO NOTHING;

INSERT INTO public.schema_migrations (name) VALUES ('2026-11-13_schema_migrations')
ON CONFLICT (name) DO NOTHING;

COMMIT;
