-- =============================================================================
-- add versioning.table_operations
--
-- A log of operator changes to versioned tables outside the ingest: the
-- clip_versioned_table and drop_versioning_tables DAGs, and
-- `etl compress-versions apply`. Each writes one row in the same transaction as
-- its change, so a row exists exactly when the change committed. Dry runs write
-- nothing. userid is the git user.name of the operator, or the Airflow user who
-- triggered the DAG run.
--
-- initialize.sql creates the same table on new databases.
-- Run at merge time against the pipeline database. Safe to re-run.
-- =============================================================================

BEGIN;

CREATE TABLE IF NOT EXISTS versioning.table_operations (
    operation_id SERIAL PRIMARY KEY,
    operation TEXT NOT NULL,
    dag_schema TEXT NOT NULL,
    version_table_name TEXT,
    params JSONB NOT NULL DEFAULT '{}',
    counts JSONB NOT NULL DEFAULT '{}',
    userid TEXT NOT NULL,
    started_at TIMESTAMP NOT NULL,
    finished_at TIMESTAMP NOT NULL
);

INSERT INTO public.schema_migrations (name) VALUES ('2026-11-19_table_operations')
ON CONFLICT (name) DO NOTHING;

COMMIT;
