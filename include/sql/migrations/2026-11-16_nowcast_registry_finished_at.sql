-- =============================================================================
-- add nowcast_registry.model_artifacts.finished_at
--
-- run_nowcast.R registers a row before the model fit. Before this migration,
-- a run that died during the fit (OOM, R error, pod eviction) left a row that
-- looked the same as a finished run, so the nowcast backfill never re-ran it.
-- finished_at is NULL until run_nowcast.R ends without error. The backfill
-- re-runs rows where it is NULL (missing_report_dates in
-- dags/common/pipeline/nowcast/registry.py).
--
-- Existing rows are marked finished only when their prediction table has rows
-- for their run_id. Rows without predictions stay NULL, which includes runs
-- that legitimately produced zero predictions (too little training history).
-- The next backfill re-runs those once; their rerun then sets finished_at.
--
-- Apply before deploying the nowcast image that calls finish_artifact().
-- Apply after 2026-11-13_schema_migrations.
-- No metadata rebuild is needed. Safe to re-run.
-- =============================================================================

BEGIN;

ALTER TABLE nowcast_registry.model_artifacts
    ADD COLUMN IF NOT EXISTS finished_at TIMESTAMPTZ;

DO $$
DECLARE
    prediction_table RECORD;
    marked BIGINT;
BEGIN
    FOR prediction_table IN
        SELECT DISTINCT registry.artifact_id, tables.table_schema, tables.table_name
        FROM nowcast_registry.model_artifacts AS registry
        JOIN information_schema.tables AS tables
            ON tables.table_name = registry.nowcaster || '_' || registry.artifact_id
           AND tables.table_schema LIKE '%\_nowcasts'
        WHERE registry.finished_at IS NULL
    LOOP
        EXECUTE format(
            'UPDATE nowcast_registry.model_artifacts AS registry
                SET finished_at = registry.created_at
              WHERE registry.finished_at IS NULL
                AND registry.artifact_id = $1
                AND EXISTS (SELECT 1 FROM %I.%I AS predictions WHERE predictions.run_id = registry.run_id)',
            prediction_table.table_schema, prediction_table.table_name
        ) USING prediction_table.artifact_id;
        GET DIAGNOSTICS marked = ROW_COUNT;
        RAISE NOTICE '%.%: % registry rows marked finished',
            prediction_table.table_schema, prediction_table.table_name, marked;
    END LOOP;
END $$;

SELECT count(*) FILTER (WHERE finished_at IS NOT NULL) AS finished,
       count(*) FILTER (WHERE finished_at IS NULL) AS unfinished
FROM nowcast_registry.model_artifacts;

INSERT INTO public.schema_migrations (name) VALUES ('2026-11-16_nowcast_registry_finished_at')
ON CONFLICT (name) DO NOTHING;

COMMIT;
