-- =============================================================================
-- add train_data_end to the nowcast registry key
--
-- The key of nowcast_registry.model_artifacts was (artifact_id, data_hash).
-- When a source publishes a release that does not change the training data
-- (for example, NSSP on Wednesday and Friday), the second report date got the
-- same data_hash, and register_artifact reused the registry row of the first
-- report date. The nowcast backfill (missing_report_dates) thus reported the
-- second report date as missing, also after each rerun.
--
-- register_artifact (delphi-api-nowcasters/R/db.R) now uses
-- ON CONFLICT (artifact_id, data_hash, train_data_end), which needs this key,
-- as in include/sql/nowcasting/init_registry_ddl.sql.
--
-- Registry rows that existing artifacts share are not split. Those artifacts
-- do not get new runs: each nowcast config now sets genuine_training, so each
-- config has a new artifact ID.
--
-- Apply before the nowcast image with the new register_artifact runs.
-- Safe to re-run.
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

INSERT INTO public.schema_migrations (name) VALUES ('2026-11-17_nowcast_registry_key_train_data_end')
ON CONFLICT (name) DO NOTHING;

COMMIT;
