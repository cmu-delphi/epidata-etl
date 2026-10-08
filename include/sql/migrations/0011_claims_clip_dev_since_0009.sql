-- =============================================================================
-- 0011: clip dev claims versions back to 2026-09-21 so a backfill can rerun
--
-- DEV ONLY. Dev ran the first 0009 (hrr -> 'zero') and claims kept ingesting
-- on that labelling. This migration removes every claims run with
-- report_ts_nominal >= 2026-09-21 (the first release date after the last
-- pre-0009 run) and restores the versioned and audit tables to their state
-- before those runs, so the backfill can replay them on the current code.
-- Prod never ran 0009 and does not need this.
--
-- Per table (inpatient_adm, outpatient_ov):
-- 1. Rows the clipped runs closed (start < cutoff <= end) are restored from
--    their latest audit entry written by an earlier run. That reopens them
--    and puts back the pipeline_run_id and report_ts_actual the closing run
--    overwrote.
-- 2. Rows the clipped runs created (start >= cutoff) are deleted.
-- 3. Audit rows the clipped runs wrote are deleted.
-- 4. The clipped pipeline_runs rows are deleted.
--
-- This relies on runs being applied in release-date order around the cutoff:
-- no run with report_ts_nominal < cutoff may have been ingested after the
-- first clipped run. The guards raise (and the transaction rolls back) if that
-- or any other assumption fails.
--
-- Triggers are disabled so the clip itself is not recorded in the audit table.
-- TRIGGER USER, not ALL: the FK system trigger needs superuser to disable.
--
-- Run at merge time, with the claims DAGs paused. Safe to re-run (a second
-- run finds no clipped runs and changes nothing). On dev, expect an hour or
-- more: step 1 scans outpatient_ov_audit (4B rows) once.
-- Afterwards: relabel dev's hrr rows 'zero' -> 'source' (dev only, the
-- 0009 driver with a different UPDATE), run the refresh_metadata_tables
-- utility DAG for inpatient_adm and outpatient_ov, then rerun the claims
-- backfill from the cutoff.
-- =============================================================================

BEGIN;

DO $$
DECLARE
    cutoff CONSTANT TIMESTAMP := '2026-09-21';
    t TEXT;
    n BIGINT;
    n_reopen BIGINT;
BEGIN
    FOREACH t IN ARRAY ARRAY['inpatient_adm', 'outpatient_ov'] LOOP
        CREATE TEMP TABLE clip_runs AS
            SELECT pipeline_run_id
            FROM versioning.pipeline_runs
            WHERE dag_name = 'claims_data'
              AND version_table_name = t
              AND report_ts_nominal >= cutoff;

        IF EXISTS (
            SELECT 1 FROM versioning.pipeline_runs
            WHERE dag_name = 'claims_data'
              AND version_table_name = t
              AND report_ts_nominal < cutoff
              AND pipeline_run_id > (SELECT min(pipeline_run_id) FROM clip_runs)
        ) THEN
            RAISE EXCEPTION '%: a run before the cutoff was ingested after a clipped run', t;
        END IF;

        EXECUTE format('ALTER TABLE claims_data_versioned.%I DISABLE TRIGGER USER', t);

        -- 1. Reopen the rows the clipped runs closed.
        EXECUTE format($q$
            CREATE TEMP TABLE clip_restore AS
            SELECT DISTINCT ON (m.ctid)
                m.ctid AS row_ctid,
                a.report_ts_nominal_end,
                a.pipeline_run_id,
                a.report_ts_actual,
                a.comments
            FROM claims_data_versioned.%1$I AS m
            JOIN claims_data_versioned.%2$I AS a
                USING (signal, geo_type, geo_value, fill_method, time_value, report_ts_nominal_start, is_deleted)
            WHERE m.report_ts_nominal_start < %3$L
              AND m.report_ts_nominal_end >= %3$L
              AND a.pipeline_run_id NOT IN (SELECT pipeline_run_id FROM clip_runs)
            ORDER BY m.ctid, a.pipeline_run_id DESC
        $q$, t, t || '_audit', cutoff);

        EXECUTE format(
            'SELECT count(*) FROM claims_data_versioned.%I WHERE report_ts_nominal_start < %L AND report_ts_nominal_end >= %L',
            t, cutoff, cutoff) INTO n_reopen;
        SELECT count(*) INTO n FROM clip_restore;
        IF n <> n_reopen THEN
            RAISE EXCEPTION '%: % rows to reopen but % have an earlier audit entry', t, n_reopen, n;
        END IF;
        IF EXISTS (SELECT 1 FROM clip_restore WHERE report_ts_nominal_end >= cutoff) THEN
            RAISE EXCEPTION '%: an earlier audit entry already ends after the cutoff', t;
        END IF;

        EXECUTE format($q$
            UPDATE claims_data_versioned.%I AS m
            SET report_ts_nominal_end = r.report_ts_nominal_end,
                pipeline_run_id = r.pipeline_run_id,
                report_ts_actual = r.report_ts_actual,
                comments = r.comments
            FROM clip_restore AS r
            WHERE m.ctid = r.row_ctid
        $q$, t);
        GET DIAGNOSTICS n = ROW_COUNT;
        RAISE NOTICE '%: reopened % rows', t, n;

        -- 2. Delete the rows the clipped runs created.
        EXECUTE format(
            'SELECT count(*) FROM claims_data_versioned.%I WHERE report_ts_nominal_start >= %L '
            'AND pipeline_run_id NOT IN (SELECT pipeline_run_id FROM clip_runs)',
            t, cutoff) INTO n;
        IF n > 0 THEN
            RAISE EXCEPTION '%: % rows after the cutoff belong to runs that are not clipped', t, n;
        END IF;
        EXECUTE format('DELETE FROM claims_data_versioned.%I WHERE report_ts_nominal_start >= %L', t, cutoff);
        GET DIAGNOSTICS n = ROW_COUNT;
        RAISE NOTICE '%: deleted % rows', t, n;

        -- 3. Delete the audit rows the clipped runs wrote.
        EXECUTE format(
            'DELETE FROM claims_data_versioned.%I WHERE pipeline_run_id IN (SELECT pipeline_run_id FROM clip_runs)',
            t || '_audit');
        GET DIAGNOSTICS n = ROW_COUNT;
        RAISE NOTICE '%: deleted % audit rows', t, n;

        EXECUTE format('ALTER TABLE claims_data_versioned.%I ENABLE TRIGGER USER', t);

        -- 4. Delete the clipped runs. The FKs fail here if any row still points at one.
        DELETE FROM versioning.pipeline_runs WHERE pipeline_run_id IN (SELECT pipeline_run_id FROM clip_runs);
        GET DIAGNOSTICS n = ROW_COUNT;
        RAISE NOTICE '%: deleted % pipeline_runs', t, n;

        DROP TABLE clip_runs, clip_restore;
    END LOOP;
END $$;

COMMIT;

VACUUM (ANALYZE) claims_data_versioned.inpatient_adm;
VACUUM (ANALYZE) claims_data_versioned.inpatient_adm_audit;
VACUUM (ANALYZE) claims_data_versioned.outpatient_ov;
VACUUM (ANALYZE) claims_data_versioned.outpatient_ov_audit;
