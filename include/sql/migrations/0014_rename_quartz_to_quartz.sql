-- =============================================================================
-- 0014: rename the quartz schemas, raw-record table, and ledger rows to quartz
--
-- The indicator is published as Quartz. PIPELINE_ID in
-- dags/delphi_quartz/utils/constants.py is now "quartz", so the renamed DAGs
-- write to the quartz and quartz_versioned schemas and record
-- dag_name = 'quartz' in versioning.pipeline_runs. This moves the existing
-- tables and ledger rows under the new name, so the first run after the deploy
-- versions against the existing history instead of starting an empty table.
-- The lake S3 prefix, the stash connection id, and the stash prefixes keep the
-- vendor name (see constants.py), so nothing outside Postgres moves.
--
-- ALTER SCHEMA RENAME carries every table, index, and grant with it, but
-- these objects embed the old name in their own name or contents and need
-- separate handling:
-- - the persistent raw-record table quartz_raw_records and its two indexes.
--   RAW_RECORDS_TABLE is now quartz_raw_records. It holds every raw record
--   across drops, and each run re-aggregates the affected dates from it, so
--   it is renamed, not recreated.
-- - the audit FK constraint quartz_audit_pipeline_runs, which
--   build_versioning_indices looks up by name;
-- - the audit triggers after_insert_quartz_main and after_update_quartz_main
--   and their functions. Their bodies insert into quartz_versioned.main_audit,
--   which no longer exists after the rename, so they would fail every ingest.
--   Dropping them is enough: the pg_trigger check in make_versioning_tasks
--   does not find after_insert_quartz_main and renders triggers.sql again on
--   the next ingest.
-- - metadata_main_coverage_crossref, whose source column holds the schema
--   name. The incremental metadata upsert only writes source on new keys, so
--   the existing rows are updated here.
--
-- The target schemas can already exist when this runs: the renamed DAGs ran
-- before the migration (initialize.sql creates quartz_versioned on the first
-- ingest, make_create_schema_task creates quartz), or an earlier test of the
-- rename left them behind. That is handled per object:
-- - quartz (per-run intermediates): tables left in quartz move into it. A
--   same-named table already in quartz wins, since it is the newer run of the
--   same suffix. quartz is dropped once empty.
-- - quartz.quartz_raw_records: dropped when empty, so quartz_raw_records can
--   take its name. When it holds rows the migration stops.
-- - quartz_versioned: dropped when it is an empty shell (no rows in main and
--   no pipeline_runs rows with dag_name = 'quartz'). When it holds data the
--   migration stops and the error says how to reconcile, because choosing
--   what to keep is not a decision for a migration to make on its own.
--
-- Drain the old DAGs before this runs, in this order:
-- 1. Pause the producers: quartz_covid_asset_ingestion,
--    quartz_flu_asset_ingestion, quartz_covid_backfill_asset and
--    quartz_flu_backfill_asset. Let their running tasks finish.
-- 2. Let the quartz consumer finish every queued and running run. Pausing
--    does not stop running tasks, and the renamed quartz DAG listens to
--    quartz_asset, so a quartz_asset event left unconsumed is never processed.
--    The lake watermark already counts that drop as copied, so the quartz
--    sensor does not copy it again.
-- 3. Check that the newest lake file of each assay under quartz/ has a
--    pipeline_runs row with dag_name = 'quartz' and finished_at set. Note any
--    drop that does not, and replay it with quartz_{covid,flu}_backfill_asset
--    after the deploy.
-- 4. Pause quartz, then run this migration before the renamed DAGs' first run.
--    A run of an old DAG after the rename recreates an empty
--    quartz_versioned.main through initialize.sql.
--
-- The migration stops while versioning.run_queue still holds quartz rows.
-- Backfill events enter that queue when emitted and leave it when versioned,
-- so a row means a drop that was emitted but not versioned. Renamed to quartz,
-- it would also hold the quartz queue for STALE_QUEUE_ENTRY_HOURS.
--
-- Run by hand at merge time against the pipeline database. One transaction:
-- it either completes or changes nothing. Safe to re-run: every step checks
-- for the old name first. No versioned rows change, so the metadata tables
-- need no rebuild.
-- =============================================================================

DO $$
DECLARE
    leftover record;
    quartz_raw_rows bigint := 0;
    quartz_rows bigint := 0;
    quartz_ledger bigint := 0;
    pending_drops text;
BEGIN
    IF to_regclass('versioning.run_queue') IS NOT NULL THEN
        SELECT string_agg(queue_key, ', ' ORDER BY queue_key) INTO pending_drops
        FROM versioning.run_queue WHERE dag_id = 'quartz';
        IF pending_drops IS NOT NULL THEN
            RAISE EXCEPTION USING
                MESSAGE = format('versioning.run_queue still holds quartz drops: %s. Nothing was changed.', pending_drops),
                HINT = 'Let the quartz DAG version them, then re-run this migration. '
                    'For a drop whose run failed: note it, DELETE its run_queue row, re-run this migration, '
                    'and replay it with quartz_{covid,flu}_backfill_asset after the deploy.';
        END IF;
    END IF;

    -- Per-run intermediates and the persistent raw-record table.
    IF EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'quartz') THEN
        IF EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'quartz') THEN
            FOR leftover IN SELECT tablename FROM pg_tables WHERE schemaname = 'quartz' LOOP
                IF to_regclass(format('quartz.%I', leftover.tablename)) IS NULL THEN
                    EXECUTE format('ALTER TABLE quartz.%I SET SCHEMA quartz', leftover.tablename);
                ELSE
                    EXECUTE format('DROP TABLE quartz.%I', leftover.tablename);
                END IF;
            END LOOP;
            -- No CASCADE: anything other than tables left in quartz stops the migration.
            DROP SCHEMA quartz;
        ELSE
            ALTER SCHEMA quartz RENAME TO quartz;
        END IF;
    END IF;

    IF to_regclass('quartz.quartz_raw_records') IS NOT NULL THEN
        IF to_regclass('quartz.quartz_raw_records') IS NOT NULL THEN
            SELECT count(*) INTO quartz_raw_rows FROM quartz.quartz_raw_records;
            IF quartz_raw_rows > 0 THEN
                RAISE EXCEPTION USING
                    MESSAGE = format(
                        'quartz.quartz_raw_records already holds %s rows. Nothing was changed.',
                        quartz_raw_rows
                    ),
                    HINT = 'The quartz pipeline ran before this migration. Pause the quartz DAGs. To keep its rows, first '
                        'INSERT INTO quartz.quartz_raw_records SELECT * FROM quartz.quartz_raw_records ON CONFLICT (result_id) DO NOTHING. '
                        'Then DROP TABLE quartz.quartz_raw_records and re-run this migration.';
            END IF;
            RAISE NOTICE 'Dropping empty quartz.quartz_raw_records, created before this migration ran';
            DROP TABLE quartz.quartz_raw_records;
        END IF;
        ALTER TABLE quartz.quartz_raw_records RENAME TO quartz_raw_records;
        ALTER INDEX IF EXISTS quartz.quartz_raw_records_pkey RENAME TO quartz_raw_records_pkey;
        ALTER INDEX IF EXISTS quartz.quartz_raw_records_assay_time_value RENAME TO quartz_raw_records_assay_time_value;
    END IF;

    -- Versioned history.
    IF EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'quartz_versioned') THEN
        IF EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'quartz_versioned') THEN
            IF to_regclass('quartz_versioned.main') IS NOT NULL THEN
                EXECUTE 'SELECT count(*) FROM quartz_versioned.main' INTO quartz_rows;
            END IF;
            SELECT count(*) INTO quartz_ledger FROM versioning.pipeline_runs WHERE dag_name = 'quartz';
            IF quartz_rows > 0 OR quartz_ledger > 0 THEN
                RAISE EXCEPTION USING
                    MESSAGE = format(
                        'quartz_versioned already holds data: %s rows in main, %s pipeline_runs rows with dag_name = quartz. Nothing was changed.',
                        quartz_rows, quartz_ledger
                    ),
                    HINT = 'Something ran as quartz before this migration (a DAG run after the deploy, or an earlier test of the rename). '
                        'Pause quartz, quartz_covid_asset_ingestion and quartz_flu_asset_ingestion and note the report_ts_nominal of those runs. '
                        'If their rows are disposable: DROP SCHEMA quartz_versioned CASCADE; '
                        'DELETE FROM versioning.pipeline_runs WHERE dag_name = ''quartz''; '
                        'DELETE FROM versioning.run_queue WHERE dag_id = ''quartz''; re-run this migration; then replay those drops '
                        'with quartz_covid_backfill_asset / quartz_flu_backfill_asset so they version on top of the moved history.';
            END IF;
            RAISE NOTICE 'Dropping empty quartz_versioned, created before this migration ran';
            DROP SCHEMA quartz_versioned CASCADE;
        END IF;
        ALTER SCHEMA quartz_versioned RENAME TO quartz_versioned;
    END IF;

    IF to_regclass('quartz_versioned.main') IS NOT NULL THEN
        DROP TRIGGER IF EXISTS after_insert_quartz_main ON quartz_versioned.main;
        DROP TRIGGER IF EXISTS after_update_quartz_main ON quartz_versioned.main;
    END IF;
    DROP FUNCTION IF EXISTS after_insert_function_quartz_main();
    DROP FUNCTION IF EXISTS after_update_function_quartz_main();

    IF EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'quartz_audit_pipeline_runs'
          AND conrelid = to_regclass('quartz_versioned.main_audit')
    ) THEN
        ALTER TABLE quartz_versioned.main_audit
            RENAME CONSTRAINT quartz_audit_pipeline_runs TO quartz_audit_pipeline_runs;
    END IF;

    IF to_regclass('quartz_versioned.metadata_main_coverage_crossref') IS NOT NULL THEN
        UPDATE quartz_versioned.metadata_main_coverage_crossref SET source = 'quartz' WHERE source = 'quartz';
    END IF;

    UPDATE versioning.pipeline_runs SET dag_name = 'quartz' WHERE dag_name = 'quartz';
END $$;
