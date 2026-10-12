-- =============================================================================
-- 0013: rename the nickel schemas and ledger rows to nickel
--
-- The indicator is published as Nickel. PIPELINE_ID in
-- dags/delphi_nickel/utils/constants.py is now "nickel", so the renamed DAGs
-- write to the nickel and nickel_versioned schemas and record
-- dag_name = 'nickel' in versioning.pipeline_runs. This moves the existing
-- tables and ledger rows under the new name, so the first run after the deploy
-- versions against the existing history instead of starting an empty table.
-- The S3 prefix, the SFTP connection id, and the DP source key keep the
-- vendor name (see constants.py), so nothing outside Postgres moves.
--
-- ALTER SCHEMA RENAME carries every table, index, and grant with it, but
-- three objects embed the old schema name in their own name and need
-- separate handling:
-- - the audit FK constraint nickel_audit_pipeline_runs, which
--   build_versioning_indices looks up by name;
-- - the audit triggers after_insert_nickel_main and
--   after_update_nickel_main and their functions. Their bodies insert into
--   nickel_versioned.main_audit, which no longer exists after the rename,
--   so they would fail every ingest. Dropping them is enough: the pg_trigger
--   check in make_versioning_tasks does not find after_insert_nickel_main and
--   renders triggers.sql again on the next ingest.
--
-- Pause the nickel DAGs before this runs. A run of the old DAG after the
-- rename recreates an empty nickel_versioned.main through initialize.sql.
--
-- Run by hand at merge time against the pipeline database, before the first
-- run of the renamed DAGs. Safe to re-run: every step checks for the old name
-- first. No versioned rows change, so the metadata tables need no rebuild.
-- =============================================================================

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'nickel') THEN
        ALTER SCHEMA nickel RENAME TO nickel;
    END IF;

    IF EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'nickel_versioned') THEN
        ALTER SCHEMA nickel_versioned RENAME TO nickel_versioned;
    END IF;

    IF to_regclass('nickel_versioned.main') IS NOT NULL THEN
        DROP TRIGGER IF EXISTS after_insert_nickel_main ON nickel_versioned.main;
        DROP TRIGGER IF EXISTS after_update_nickel_main ON nickel_versioned.main;
    END IF;
    DROP FUNCTION IF EXISTS after_insert_function_nickel_main();
    DROP FUNCTION IF EXISTS after_update_function_nickel_main();

    IF EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'nickel_audit_pipeline_runs'
          AND conrelid = to_regclass('nickel_versioned.main_audit')
    ) THEN
        ALTER TABLE nickel_versioned.main_audit
            RENAME CONSTRAINT nickel_audit_pipeline_runs TO nickel_audit_pipeline_runs;
    END IF;

    UPDATE versioning.pipeline_runs SET dag_name = 'nickel' WHERE dag_name = 'nickel';

    IF to_regclass('versioning.run_queue') IS NOT NULL THEN
        UPDATE versioning.run_queue SET dag_id = 'nickel' WHERE dag_id = 'nickel';
    END IF;
END $$;
