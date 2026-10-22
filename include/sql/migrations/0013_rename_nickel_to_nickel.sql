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
-- The target schemas can already exist when this runs: the renamed DAGs ran
-- before the migration (initialize.sql creates nickel_versioned on the first
-- ingest, make_create_schema_task creates nickel), or an earlier test of the
-- rename left them behind. That is handled per schema:
-- - nickel (per-run intermediates): tables left in nickel move into it. A
--   same-named table already in nickel wins, since it is the newer run of the
--   same suffix. nickel is dropped once empty.
-- - nickel_versioned: dropped when it is an empty shell (no rows in main and
--   no pipeline_runs rows with dag_name = 'nickel'). When it holds data the
--   migration stops and the error says how to reconcile, because choosing
--   what to keep is not a decision for a migration to make on its own.
--
-- Pause the nickel DAGs before this runs, and run it before the renamed
-- DAGs' first run. A run of the old DAG after the rename recreates an empty
-- nickel_versioned.main through initialize.sql.
--
-- Run by hand at merge time against the pipeline database. One transaction:
-- it either completes or changes nothing. Safe to re-run: every step checks
-- for the old name first. No versioned rows change, so the metadata tables
-- need no rebuild.
-- =============================================================================

DO $$
DECLARE
    leftover record;
    nickel_rows bigint := 0;
    nickel_ledger bigint := 0;
BEGIN
    -- Per-run intermediates.
    IF EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'nickel') THEN
        IF EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'nickel') THEN
            FOR leftover IN SELECT tablename FROM pg_tables WHERE schemaname = 'nickel' LOOP
                IF to_regclass(format('nickel.%I', leftover.tablename)) IS NULL THEN
                    EXECUTE format('ALTER TABLE nickel.%I SET SCHEMA nickel', leftover.tablename);
                ELSE
                    EXECUTE format('DROP TABLE nickel.%I', leftover.tablename);
                END IF;
            END LOOP;
            -- No CASCADE: anything other than tables left in nickel stops the migration.
            DROP SCHEMA nickel;
        ELSE
            ALTER SCHEMA nickel RENAME TO nickel;
        END IF;
    END IF;

    -- Versioned history.
    IF EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'nickel_versioned') THEN
        IF EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'nickel_versioned') THEN
            IF to_regclass('nickel_versioned.main') IS NOT NULL THEN
                EXECUTE 'SELECT count(*) FROM nickel_versioned.main' INTO nickel_rows;
            END IF;
            SELECT count(*) INTO nickel_ledger FROM versioning.pipeline_runs WHERE dag_name = 'nickel';
            IF nickel_rows > 0 OR nickel_ledger > 0 THEN
                RAISE EXCEPTION USING
                    MESSAGE = format(
                        'nickel_versioned already holds data: %s rows in main, %s pipeline_runs rows with dag_name = nickel. Nothing was changed.',
                        nickel_rows, nickel_ledger
                    ),
                    HINT = 'Something ran as nickel before this migration (a DAG run after the deploy, or an earlier test of the rename). '
                        'Pause nickel and nickel_asset_ingestion and note the report_ts_nominal of those runs. If their rows are disposable: '
                        'DROP SCHEMA nickel_versioned CASCADE; DELETE FROM versioning.pipeline_runs WHERE dag_name = ''nickel''; '
                        'DELETE FROM versioning.run_queue WHERE dag_id = ''nickel''; re-run this migration; then replay those source dates '
                        'with nickel_asset_backfill so they version on top of the moved history.';
            END IF;
            RAISE NOTICE 'Dropping empty nickel_versioned, created before this migration ran';
            DROP SCHEMA nickel_versioned CASCADE;
        END IF;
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
