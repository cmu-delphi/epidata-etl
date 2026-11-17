-- =============================================================================
-- add train_data_end to the nowcast registry key, and split shared rows
--
-- The key of nowcast_registry.model_artifacts was (artifact_id, data_hash).
-- When a source publishes a release that does not change the training data
-- (for example, NSSP on Wednesday and Friday), the second report date got the
-- same data_hash. register_artifact then reused the registry row of the first
-- report date, with its train_data_end. The predictions of the second report
-- date were written with the run_id of that row, but the registry had no row
-- for the second report date. The nowcast backfill (missing_report_dates)
-- thus reported the second report date as missing, also after each rerun.
--
-- This migration:
-- 1. Changes the key to (artifact_id, data_hash, train_data_end), as in
--    include/sql/nowcasting/init_registry_ddl.sql and register_artifact.
-- 2. For each prediction row whose report_time is not the train_data_end of
--    its registry row (a shared row), adds a registry row that is a copy of
--    the shared row with train_data_end = report_time. train_data_start moves
--    by the same number of days. finished_at stays as in the shared row.
--    The model cache URI of the copy is the run_id of the shared row if the
--    shared row did the fit; the fit is the same.
-- 3. Points those prediction rows to the new registry row.
--
-- Rows are only added and updated, so no superuser is needed.
-- Apply after 2026-11-17_nowcast_canonical_artifact_ids. 2026-11-17_nowcast_canonical_artifact_ids maps registry rows by data_hash only, so it can map
-- the row of one report date to the row of another report date with the
-- same data. Step 2 splits those rows too.
-- Pause the nowcast, nowcast backfill and nowcast evaluation DAGs of all
-- pipelines, and deploy the nowcast image with the new register_artifact
-- first. To do a dry run, replace the COMMIT at the end with ROLLBACK; the
-- NOTICEs list each split.
-- No metadata rebuild is needed. Safe to re-run: when no prediction rows
-- remain on a shared row, nothing changes.
-- =============================================================================

BEGIN;

ALTER TABLE nowcast_registry.model_artifacts
    DROP CONSTRAINT IF EXISTS model_artifacts_artifact_id_data_hash_key;
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'model_artifacts_artifact_id_data_hash_train_data_end_key'
          AND conrelid = 'nowcast_registry.model_artifacts'::regclass
    ) THEN
        ALTER TABLE nowcast_registry.model_artifacts
            ADD CONSTRAINT model_artifacts_artifact_id_data_hash_train_data_end_key
            UNIQUE (artifact_id, data_hash, train_data_end);
    END IF;
END $$;

DO $$
DECLARE
    prediction_table RECORD;
    added BIGINT;
    moved BIGINT;
BEGIN
    FOR prediction_table IN
        SELECT tables.table_schema, tables.table_name
        FROM information_schema.tables AS tables
        WHERE tables.table_schema LIKE '%\_nowcasts'
          AND EXISTS (
              SELECT 1 FROM nowcast_registry.model_artifacts AS registry
              WHERE tables.table_name = registry.nowcaster || '_' || registry.artifact_id
          )
        ORDER BY tables.table_schema, tables.table_name
    LOOP
        EXECUTE format(
            'CREATE TEMP TABLE shared_predictions ON COMMIT DROP AS
             SELECT DISTINCT predictions.run_id, predictions.report_time
             FROM %I.%I AS predictions
             JOIN nowcast_registry.model_artifacts AS registry ON registry.run_id = predictions.run_id
             WHERE predictions.report_time <> registry.train_data_end',
            prediction_table.table_schema, prediction_table.table_name
        );

        INSERT INTO nowcast_registry.model_artifacts
            (source, signal, nowcaster, artifact_id, created_at, finished_at, obsolete_at, train_data_start,
             train_data_end, data_hash, s3_model_uri, params, geo_types)
        SELECT shared.source, shared.signal, shared.nowcaster, shared.artifact_id, shared.created_at,
               shared.finished_at, shared.obsolete_at,
               shared.train_data_start + (shared_predictions.report_time - shared.train_data_end),
               shared_predictions.report_time, shared.data_hash,
               CASE WHEN shared.s3_model_uri ~ '^[0-9]+$' THEN shared.s3_model_uri
                    WHEN shared.s3_model_uri IS NOT NULL THEN shared.run_id::text
               END,
               shared.params, shared.geo_types
        FROM shared_predictions
        JOIN nowcast_registry.model_artifacts AS shared ON shared.run_id = shared_predictions.run_id
        ON CONFLICT (artifact_id, data_hash, train_data_end) DO NOTHING;
        GET DIAGNOSTICS added = ROW_COUNT;

        EXECUTE format(
            'UPDATE %I.%I AS predictions
             SET run_id = split.run_id
             FROM shared_predictions
             JOIN nowcast_registry.model_artifacts AS shared ON shared.run_id = shared_predictions.run_id
             JOIN nowcast_registry.model_artifacts AS split
                 ON split.artifact_id = shared.artifact_id
                AND split.data_hash = shared.data_hash
                AND split.train_data_end = shared_predictions.report_time
             WHERE predictions.run_id = shared_predictions.run_id
               AND predictions.report_time = shared_predictions.report_time',
            prediction_table.table_schema, prediction_table.table_name
        );
        GET DIAGNOSTICS moved = ROW_COUNT;

        IF moved > 0 THEN
            RAISE NOTICE '%.%: added % registry rows, moved % predictions',
                prediction_table.table_schema, prediction_table.table_name, added, moved;
        END IF;
        DROP TABLE shared_predictions;
    END LOOP;
END $$;

INSERT INTO public.schema_migrations (name) VALUES ('2026-11-17_nowcast_registry_key_train_data_end')
ON CONFLICT (name) DO NOTHING;

COMMIT;
